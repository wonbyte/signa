package remittance

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/wonbyte/signa/internal/claims"
	"github.com/wonbyte/signa/internal/outbox"
	remittancev1 "github.com/wonbyte/signa/internal/pb/remittance/v1"
	"github.com/wonbyte/signa/internal/testdb"
)

// This file is the first cross-service event flow of the system: claims ->
// NATS JetStream -> remittance. It runs the REAL claims Service and claims
// outbox publisher, the REAL NATS broker, the REAL remittance consumer and
// adjust job, and the REAL remittance gRPC server over bufconn. Each service has
// its own Postgres database, and the checks read each one.
//
// It skips unless SIGNA_TEST_NATS_URL is set. The claims and remittance
// databases come from SIGNA_TEST_CLAIMS_DSN and SIGNA_TEST_REMITTANCE_DSN through
// testdb.Pool, which skips on its own when they are missing.
//
// The rules checked are S10 (settled never exceeds billed, enforced by the
// database and seen through the wire), S10b (a reversed claim ends with settled
// = 0), S6 (every committed claims event is applied), and S6b (a redelivered
// event is applied once).

// e2eNatsEnv is the environment variable that holds the NATS URL for this test.
const e2eNatsEnv = "SIGNA_TEST_NATS_URL"

// claimsPaidSubject is a literal subject the claims service publishes on. It is
// used to find which stream owns the claims events.
const claimsPaidSubject = "claims.claim.paid"

// e2eClaimsStreamName is the name the claims service gives its stream. It is
// used only when no stream owns the claims subjects yet.
const e2eClaimsStreamName = "CLAIMS"

// e2eMember, e2eNDC, e2eDate and the amounts are the fill the test bills. The
// split is the same as in the claims tests: cost 2500, copay 1000, plan 1500.
const (
	e2eMember   = "m1"
	e2eNDC      = "00002-3228-30"
	e2eCost     = int64(2500)
	e2eCopay    = int64(1000)
	e2ePlanPaid = e2eCost - e2eCopay
)

// e2eWaitFor is the longest the test waits for the consumer to show a state.
// The loops poll once a second or less, so this is many passes.
const e2eWaitFor = 5 * time.Second

// e2eConsumerLife is the context lifetime given to one consumer run. The test
// stops the run early when the state it waits for has appeared.
const e2eConsumerLife = 10 * time.Second

// TestE2EClaimsToRemittance runs one claim from billing to adjustment across the
// two services. The steps are:
//
//  1. The claims service bills a fill. Its outbox row is published to NATS.
//  2. The remittance consumer applies the paid event: the claim is billed at
//     the plan share, and nothing is settled yet.
//  3. The plan pays the plan share over gRPC. Settled reaches billed (S10).
//  4. The claims service reverses the claim. The reversed event is published
//     and the consumer marks the claim reversed. Settled is still the plan share.
//  5. The adjust job takes the money back: settled becomes 0 with a -1500 line
//     (S10b).
//  6. Both events are redelivered to a fresh consumer with the same name. The
//     inbox holds exactly one row per event, and the settlement does not move
//     (S6b).
func TestE2EClaimsToRemittance(t *testing.T) {
	natsURL := os.Getenv(e2eNatsEnv)
	if natsURL == "" {
		t.Skipf("set %s to run this test", e2eNatsEnv)
	}
	ctx := context.Background()
	// The logs of the services are discarded. The test checks database state and
	// the wire, not the log lines.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Each database is emptied, and the claims side also loses its outbox, so only
	// the events of this test are published. Both pools hold a lock for their
	// service, so no other package touches these tables while the test runs.
	claimsPool := testdb.Pool(t, "claims", "claims", "members", "idempotency_keys", "outbox", "inbox")
	remitPool := testdb.Pool(t, "remittance", "remit_lines", "remit_claims", "idempotency_keys", "outbox", "inbox")

	// Connect to NATS with a JetStream context. The test uses the real CLAIMS
	// stream, not a copy, because the claims service publishes to fixed subjects
	// and two streams cannot both own claims.claim.>.
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect to NATS at %s: %v", natsURL, err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	stream := e2eClaimsStream(t, js)

	// The consumer name is unique to this run, so the test never shares a durable
	// with an earlier run or with the real service. It is deleted at cleanup.
	consumerName := "remittance_e2e_" + e2eRandHex(t, 6)
	t.Cleanup(func() {
		// Cleanup runs after the test, so it uses a fresh context. The error is
		// ignored: the consumer may already be gone.
		_ = js.DeleteConsumer(context.Background(), stream, consumerName)
	})

	// The member the claim is billed to. It is inserted with raw SQL, the same
	// values as the claims tests use for m1.
	if _, err := claimsPool.Exec(ctx,
		`INSERT INTO members (member_id, plan_id, active, copay_minor, coverage_start, coverage_end)
		 VALUES ($1, 'plan-a', true, $2, '2020-01-01', NULL)`,
		e2eMember, e2eCopay); err != nil {
		t.Fatalf("seed member: %v", err)
	}

	// The claims side is the real service and the real publisher, with the real
	// JetStream sink. The publisher batch is the default used by the binary.
	csvc := claims.NewService(claimsPool, time.Hour)
	cpub := outbox.NewPublisher(claimsPool, outbox.NewJetStreamSink(js), 100, logger)

	// Step 1: bill the fill and publish its event. The claims DB is empty, so the
	// publisher must send exactly one event: the bill.
	billKey := "e2e-bill-" + e2eRandHex(t, 8)
	bill, err := csvc.Bill(ctx, billKey, claims.BillRequest{
		MemberID:       e2eMember,
		NDC:            e2eNDC,
		Quantity:       30,
		ServiceDate:    time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC),
		IngredientCost: e2eCost,
	})
	if err != nil {
		t.Fatalf("claims Bill: %v", err)
	}
	if bill.Rejected || bill.Claim == nil {
		t.Fatalf("claims Bill rejected: %s", bill.Reason)
	}
	// The claims and remittance packages each have their own ClaimID type with
	// the same 16 bytes. The string form is the common language.
	claimID, err := ParseClaimID(bill.Claim.ID.String())
	if err != nil {
		t.Fatalf("parse claim id: %v", err)
	}
	if n, err := cpub.PublishOnce(ctx); err != nil || n != 1 {
		t.Fatalf("PublishOnce after bill = %d, %v; want 1, nil", n, err)
	}

	// Step 2: the consumer applies the paid event. The claim appears billed at the
	// plan share (C1: 2500 - 1000 copay = 1500) and nothing is settled yet.
	cons := NewConsumer(remitPool, js, stream, consumerName, logger)
	stopConsumer := e2eStartConsumer(t, cons)
	s := e2eWaitSettlement(t, remitPool, claimID, func(s *Settlement) bool {
		return s.Status == StatusBilled && s.Billed == e2ePlanPaid
	})
	stopConsumer()
	if s.Settled != 0 || len(s.Lines) != 0 {
		t.Fatalf("after paid event: settled %d lines %d, want 0 and 0", s.Settled, len(s.Lines))
	}

	// Step 3: the plan pays the plan share over the real gRPC server. Settled
	// equals billed, which the S10 bound allows.
	conn := newTestConn(t, remitPool)
	rc := remittancev1.NewRemittanceServiceClient(conn)
	paid := recordRPC(t, rc, "e2e-remit-"+e2eRandHex(t, 8), claimID, e2ePlanPaid)
	if paid.GetOutcome().GetRejected() {
		t.Fatalf("RecordRemittance %d rejected: %s", e2ePlanPaid, paid.GetOutcome().GetReason())
	}
	if got := paid.GetOutcome().GetSettlement().GetSettledMinor(); got != e2ePlanPaid {
		t.Fatalf("settled after remit = %d, want %d", got, e2ePlanPaid)
	}

	// Step 4: reverse the claim, publish the reversed event, and let the consumer
	// apply it. The status moves to reversed; the money is still on the books until
	// the adjust job runs.
	rev, err := csvc.Reverse(ctx, "e2e-reverse-"+e2eRandHex(t, 8), bill.Claim.ID)
	if err != nil {
		t.Fatalf("claims Reverse: %v", err)
	}
	if rev.Rejected {
		t.Fatalf("claims Reverse rejected: %s", rev.Reason)
	}
	if n, err := cpub.PublishOnce(ctx); err != nil || n != 1 {
		t.Fatalf("PublishOnce after reverse = %d, %v; want 1, nil", n, err)
	}
	stopConsumer = e2eStartConsumer(t, cons)
	s = e2eWaitSettlement(t, remitPool, claimID, func(s *Settlement) bool {
		return s.Status == StatusReversed
	})
	stopConsumer()
	if s.Settled != e2ePlanPaid {
		t.Fatalf("after reversed event: settled %d, want %d (the adjust job has not run yet)", s.Settled, e2ePlanPaid)
	}

	// Step 5: the adjust job settles the reversed claim to 0 (S10b). It adds one
	// negative line that takes the plan share back.
	adj := NewAdjuster(remitPool, 100, logger)
	if _, err := adj.AdjustOnce(ctx); err != nil {
		t.Fatalf("AdjustOnce: %v", err)
	}
	s, err = GetSettlement(ctx, remitPool, claimID)
	if err != nil {
		t.Fatalf("GetSettlement after adjust: %v", err)
	}
	if s.Status != StatusReversed || s.Settled != 0 {
		t.Fatalf("after adjust: status %s settled %d, want reversed and 0 (S10b)", s.Status, s.Settled)
	}
	if !e2eHasLine(s, -e2ePlanPaid) {
		t.Fatalf("after adjust: no line of %d in %+v", -e2ePlanPaid, s.Lines)
	}

	// Step 6: S6b. Both claims events are in the claims outbox, so each has an
	// event id. Nothing new is pending, so a publish sends zero. Then the durable
	// consumer is deleted and created again under the same name, which makes NATS
	// redeliver the whole stream. Every message is seen twice, once per run, and
	// the inbox must still hold one row per event id.
	eventIDs := e2eEventIDs(t, claimsPool, claimID.String())
	if len(eventIDs) != 2 {
		t.Fatalf("claims outbox event ids for the claim = %d, want 2 (paid and reversed)", len(eventIDs))
	}
	if n, err := cpub.PublishOnce(ctx); err != nil || n != 0 {
		t.Fatalf("PublishOnce with nothing new = %d, %v; want 0, nil", n, err)
	}
	if err := js.DeleteConsumer(ctx, stream, consumerName); err != nil {
		t.Fatalf("delete consumer for redelivery: %v", err)
	}
	stopConsumer = e2eStartConsumer(t, cons)
	e2eWaitAcked(t, js, stream, consumerName)
	stopConsumer()

	if n := e2eInboxRows(t, remitPool, consumerName, eventIDs); n != 2 {
		t.Fatalf("inbox rows for the two claims events = %d, want exactly 2 (S6b)", n)
	}
	// The redelivery must not have changed the money either: still 0 settled and
	// the same two lines (the remit and the adjustment).
	s, err = GetSettlement(ctx, remitPool, claimID)
	if err != nil {
		t.Fatalf("GetSettlement after redelivery: %v", err)
	}
	if s.Settled != 0 || len(s.Lines) != 2 {
		t.Fatalf("after redelivery: settled %d lines %d, want 0 and 2 (S6b)", s.Settled, len(s.Lines))
	}
}

// e2eClaimsStream returns the name of the JetStream stream that owns the claims
// subjects. A stream named by the claims binary is reused when it exists. When no
// stream owns the subjects, the test creates CLAIMS with the same settings the
// claims binary uses, so the two agree on it. The stream is not deleted, because
// the claims binary and other runs share it.
func e2eClaimsStream(t *testing.T, js jetstream.JetStream) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// StreamNameBySubject asks the broker which stream listens on the literal
	// subject. ErrStreamNotFound means nobody owns it, which is the only case that
	// needs a new stream.
	name, err := js.StreamNameBySubject(ctx, claimsPaidSubject)
	if err == nil {
		return name
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatalf("look up stream for %s: %v", claimsPaidSubject, err)
	}

	// CreateOrUpdate, not Create: the claims binary may create the same stream at
	// the same moment, and both must succeed. The settings match the claims binary
	// (file storage, a two minute duplicate window, subjects claims.>).
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       e2eClaimsStreamName,
		Subjects:   []string{"claims.>"},
		Storage:    jetstream.FileStorage,
		Duplicates: 2 * time.Minute,
	}); err != nil {
		t.Fatalf("create stream %s: %v", e2eClaimsStreamName, err)
	}
	return e2eClaimsStreamName
}

// e2eStartConsumer runs the consumer in a goroutine with a context that lasts
// e2eConsumerLife. The returned stop function cancels the run and waits for it
// to return. stop is safe to call more than once; the cleanup calls it too, so a
// failed test does not leave the consumer running. A run that ends with an error
// other than a context end fails the test when it is stopped.
func e2eStartConsumer(t *testing.T, c *Consumer) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), e2eConsumerLife)
	done := make(chan error, 1)
	go func() {
		// batch 10 keeps each fetch small, so the test sees the events soon after
		// they are published.
		done <- c.Run(ctx, 10)
	}()

	// sync.Once makes stop idempotent: the explicit call and the cleanup can both
	// run without waiting twice on done.
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("consumer Run: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// e2eWaitSettlement polls GetSettlement until want returns true for the claim,
// and returns the settlement that matched. A claim that is not there yet is not
// an error: the consumer has not applied its event yet. Any other error fails the
// test. After e2eWaitFor the test fails with the last state it saw.
func e2eWaitSettlement(t *testing.T, pool *pgxpool.Pool, id ClaimID, want func(*Settlement) bool) *Settlement {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(e2eWaitFor)
	for {
		s, err := GetSettlement(ctx, pool, id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetSettlement(%s): %v", id, err)
		}
		if err == nil && want(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("settlement of %s not in the wanted state after %s (last: %+v)", id, e2eWaitFor, s)
		}
		// A short pause keeps the poll from spinning on the database.
		time.Sleep(20 * time.Millisecond)
	}
}

// e2eWaitAcked waits until the durable consumer has acknowledged every message in
// the stream. The consumer's ack floor is the last acknowledged sequence number
// of the stream, and the stream's last sequence is the newest message. When the
// floor reaches the newest message, every redelivered event has been handled. It
// also checks that the consumer has delivered something, so a consumer that
// starts at the end of the stream cannot pass this check without redelivery.
func e2eWaitAcked(t *testing.T, js jetstream.JetStream, stream, consumer string) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(e2eWaitFor)
	for {
		s, err := js.Stream(ctx, stream)
		if err != nil {
			t.Fatalf("stream %s: %v", stream, err)
		}
		si, err := s.Info(ctx)
		if err != nil {
			t.Fatalf("stream %s info: %v", stream, err)
		}
		c, err := js.Consumer(ctx, stream, consumer)
		if err != nil {
			t.Fatalf("consumer %s: %v", consumer, err)
		}
		ci, err := c.Info(ctx)
		if err != nil {
			t.Fatalf("consumer %s info: %v", consumer, err)
		}
		if ci.Delivered.Stream > 0 && ci.AckFloor.Stream >= si.State.LastSeq {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("consumer %s acked up to %d of %d after %s (delivered %d)",
				consumer, ci.AckFloor.Stream, si.State.LastSeq, e2eWaitFor, ci.Delivered.Stream)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// e2eEventIDs returns the event ids of the claims outbox rows for one claim, in
// outbox order. The ids are read as text, the same form the consumer puts in the
// inbox and the broker puts in Nats-Msg-Id.
func e2eEventIDs(t *testing.T, pool *pgxpool.Pool, aggregate string) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT event_id::text FROM outbox WHERE aggregate_id = $1 ORDER BY id`, aggregate)
	if err != nil {
		t.Fatalf("query outbox event ids: %v", err)
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan event id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate event ids: %v", err)
	}
	return ids
}

// e2eInboxRows counts the inbox rows that belong to consumer and to one of the
// given event ids. A duplicate delivery that was applied twice would not change
// this count, because the inbox key is (event_id, consumer). The count is what
// S6b says: one row per event, however many times it was delivered.
func e2eInboxRows(t *testing.T, pool *pgxpool.Pool, consumer string, eventIDs []string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM inbox WHERE consumer = $1 AND event_id::text = ANY($2)`,
		consumer, eventIDs,
	).Scan(&n); err != nil {
		t.Fatalf("count inbox rows: %v", err)
	}
	return n
}

// e2eHasLine reports whether the settlement has a line with exactly amount. It is
// used to check that the adjust job wrote the take-back line.
func e2eHasLine(s *Settlement, amount int64) bool {
	for _, l := range s.Lines {
		if l.Amount == amount {
			return true
		}
	}
	return false
}

// e2eRandHex returns n random bytes as lowercase hex, so names and keys do not
// repeat across runs. It fails the test only if the operating system random
// source fails.
func e2eRandHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("random bytes: %v", err)
	}
	return hex.EncodeToString(b)
}
