package remittance

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/wonbyte/signa/internal/claims"
	"github.com/wonbyte/signa/internal/outbox"
	"github.com/wonbyte/signa/internal/testdb"
)

// These tests check the consumer. The handler tests feed fake messages straight
// into Handle, so they need only Postgres and no broker. The NATS test at the end
// runs the real pull loop and skips unless SIGNA_TEST_NATS_URL is set.
//
// They check design facts 4 and 9 and rules S6, S6b and S10b's input, the claim
// projection.

// fakeMsg is a jetstream.Msg for unit tests. Headers, Subject, Data, Ack, Nak and
// Term carry real behaviour: the tests read the headers and the payload, and
// count the acks, naks and terms. The other methods return zero values, because
// Handle does not call them.
type fakeMsg struct {
	// headers are the message headers. Nats-Msg-Id is the event id.
	headers nats.Header
	// subject is the subject the message was published on.
	subject string
	// data is the message body, the JSON ClaimEvent.
	data []byte
	// acked, naked and termed count the calls to Ack, Nak and Term.
	acked, naked, termed int
	// delivered is the delivery count Metadata reports. Zero means the fake has no
	// metadata, which Handle treats as the first delivery.
	delivered uint64
	// delays records the delay of each NakWithDelay call, in call order.
	delays []time.Duration
}

// fakeMsg implements jetstream.Msg. The assertion fails the build if the
// interface changes.
var _ jetstream.Msg = (*fakeMsg)(nil)

// Metadata returns the delivery count set in the delivered field and a fixed
// stream sequence, or no metadata when delivered is zero.
func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) {
	if m.delivered == 0 {
		return nil, nil
	}
	return &jetstream.MsgMetadata{
		NumDelivered: m.delivered,
		Sequence:     jetstream.SequencePair{Stream: 42},
	}, nil
}

// Data returns the body.
func (m *fakeMsg) Data() []byte { return m.data }

// Headers returns the headers.
func (m *fakeMsg) Headers() nats.Header { return m.headers }

// Subject returns the subject.
func (m *fakeMsg) Subject() string { return m.subject }

// Reply returns an empty reply subject, because the fake is not a request.
func (m *fakeMsg) Reply() string { return "" }

// Ack counts the ack.
func (m *fakeMsg) Ack() error { m.acked++; return nil }

// DoubleAck counts the ack. The handler does not use it.
func (m *fakeMsg) DoubleAck(context.Context) error { m.acked++; return nil }

// Nak counts the nak, so a test can see that a failure asked for redelivery.
func (m *fakeMsg) Nak() error { m.naked++; return nil }

// NakWithDelay counts the nak and records the delay, so a test can check that the
// delay grows with the delivery count.
func (m *fakeMsg) NakWithDelay(d time.Duration) error {
	m.naked++
	m.delays = append(m.delays, d)
	return nil
}

// InProgress does nothing. The handler does not use it.
func (m *fakeMsg) InProgress() error { return nil }

// Term counts the term, so a test can see that a message was dropped for good.
func (m *fakeMsg) Term() error { m.termed++; return nil }

// TermWithReason counts the term. The handler does not use it.
func (m *fakeMsg) TermWithReason(string) error { m.termed++; return nil }

// consumerTables is the truncation list for the consumer tests.
var consumerTables = []string{"remit_lines", "remit_claims", "idempotency_keys", "outbox", "inbox"}

// quietLogger returns a logger that discards its output, so test runs stay clean.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// consumerPool returns a migrated test pool with the consumer tables emptied.
func consumerPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "remittance", consumerTables...)
}

// makeEvent builds a claims.ClaimEvent the way the claims service does for the
// given claim, operation and status. planPaid is the plan's share. A paid event
// has a patient share of 200 on top of it, so the cost is planPaid + 200. A
// reversed event has zero amounts, which is what the claims service publishes
// (C3), so the caller passes planPaid 0 for it. The service date is fixed.
func makeEvent(id ClaimID, op string, status claims.Status, planPaid int64) claims.ClaimEvent {
	patientPay := int64(0)
	if status == claims.StatusPaid {
		patientPay = 200
	}
	return claims.ClaimEvent{
		Op:             op,
		IdempotencyKey: "key-" + op,
		ClaimID:        id.String(),
		MemberID:       "member-1",
		NDC:            "00000-0000-00",
		Quantity:       30,
		ServiceDate:    "2026-03-01",
		Cost:           planPaid + patientPay,
		Status:         status,
		PatientPay:     patientPay,
		PlanPaid:       planPaid,
	}
}

// eventBody marshals an event to the JSON body the outbox publishes.
func eventBody(t testing.TB, ev claims.ClaimEvent) []byte {
	t.Helper()
	body, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	return body
}

// newMsg builds a fake message for one event. eventID goes in the Nats-Msg-Id
// header, and subject is the claims topic the event was published on.
func newMsg(eventID, subject string, body []byte) *fakeMsg {
	return &fakeMsg{
		headers: nats.Header{"Nats-Msg-Id": {eventID}},
		subject: subject,
		data:    body,
	}
}

// newTestConsumer returns a Consumer on pool with no broker. Handle does not use
// the JetStream context, so a nil one is fine for these tests.
func newTestConsumer(pool *pgxpool.Pool) *Consumer {
	return NewConsumer(pool, nil, "CLAIMS", "remittance-test", quietLogger())
}

// projected reads the projected claim row. It reports the status and billed
// amount, and found is false when no row exists.
func projected(t testing.TB, pool *pgxpool.Pool, id ClaimID) (status string, billed int64, found bool) {
	t.Helper()
	err := pool.QueryRow(context.Background(),
		`SELECT status, billed_minor FROM remit_claims WHERE claim_id = $1`, [16]byte(id)).Scan(&status, &billed)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", 0, false
		}
		t.Fatalf("read projected claim %s: %v", id, err)
	}
	return status, billed, true
}

// inboxRows counts the inbox rows of one consumer. It shows how many events the
// consumer has applied (S6b).
func inboxRows(t testing.TB, pool *pgxpool.Pool, consumer string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM inbox WHERE consumer = $1`, consumer).Scan(&n); err != nil {
		t.Fatalf("count inbox rows: %v", err)
	}
	return n
}

// TestHandlePaidCreatesBilledRow checks the first delivery of a paid event. It
// creates a billed row with billed equal to the plan's share, writes one inbox
// row and acks the message.
func TestHandlePaidCreatesBilledRow(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	id := mustNewClaimID(t)

	msg := newMsg(mustNewClaimID(t).String(), claims.TopicClaimPaid,
		eventBody(t, makeEvent(id, "bill", claims.StatusPaid, 800)))
	if err := c.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	status, billed, found := projected(t, pool, id)
	if !found || status != "billed" || billed != 800 {
		t.Fatalf("row = %q billed %d found %v, want billed 800", status, billed, found)
	}
	if msg.acked != 1 || msg.naked != 0 {
		t.Fatalf("acked %d naked %d, want 1 and 0", msg.acked, msg.naked)
	}
	if n := inboxRows(t, pool, "remittance-test"); n != 1 {
		t.Fatalf("inbox rows = %d, want 1", n)
	}
}

// TestHandleDuplicateDelivery checks S6b. The same event id is delivered twice,
// and the second copy carries a different payload. The second copy must be acked
// without its effect, so the row keeps the first values and the inbox has one row.
func TestHandleDuplicateDelivery(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	ctx := context.Background()
	id := mustNewClaimID(t)
	eventID := mustNewClaimID(t).String()

	first := newMsg(eventID, claims.TopicClaimPaid,
		eventBody(t, makeEvent(id, "bill", claims.StatusPaid, 800)))
	if err := c.Handle(ctx, first); err != nil {
		t.Fatalf("first Handle: %v", err)
	}

	// A duplicate with a different plan share. If its effect ran, billed would move.
	dup := newMsg(eventID, claims.TopicClaimPaid,
		eventBody(t, makeEvent(id, "bill", claims.StatusPaid, 999)))
	if err := c.Handle(ctx, dup); err != nil {
		t.Fatalf("duplicate Handle: %v", err)
	}

	if dup.acked != 1 || dup.naked != 0 {
		t.Fatalf("duplicate acked %d naked %d, want 1 and 0", dup.acked, dup.naked)
	}
	_, billed, _ := projected(t, pool, id)
	if billed != 800 {
		t.Fatalf("billed after duplicate = %d, want 800 (S6b: effect ran once)", billed)
	}
	if n := inboxRows(t, pool, "remittance-test"); n != 1 {
		t.Fatalf("inbox rows = %d, want 1", n)
	}
}

// TestHandleReversed checks that a reversed event after a paid one turns the row
// reversed. billed keeps the plan's share, because the reversal changes only the
// status (see insertReversedProjectionSQL). The adjust job handles the money.
func TestHandleReversed(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	ctx := context.Background()
	id := mustNewClaimID(t)

	paid := newMsg(mustNewClaimID(t).String(), claims.TopicClaimPaid,
		eventBody(t, makeEvent(id, "bill", claims.StatusPaid, 800)))
	if err := c.Handle(ctx, paid); err != nil {
		t.Fatalf("paid Handle: %v", err)
	}
	rev := newMsg(mustNewClaimID(t).String(), claims.TopicClaimReversed,
		eventBody(t, makeEvent(id, "reverse", claims.StatusReversed, 0)))
	if err := c.Handle(ctx, rev); err != nil {
		t.Fatalf("reversed Handle: %v", err)
	}

	status, billed, _ := projected(t, pool, id)
	if status != "reversed" || billed != 800 {
		t.Fatalf("row = %q billed %d, want reversed billed 800", status, billed)
	}
}

// TestHandlePaidAfterReversed checks design fact 9 for a late paid event. The row
// is reversed, and then a paid event with a new id arrives. The paid branch uses
// DO NOTHING, so the row stays reversed, and the message is acked and applied as
// a no-op.
func TestHandlePaidAfterReversed(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	ctx := context.Background()
	id := mustNewClaimID(t)

	for _, step := range []struct {
		topic string
		ev    claims.ClaimEvent
	}{
		{claims.TopicClaimPaid, makeEvent(id, "bill", claims.StatusPaid, 800)},
		{claims.TopicClaimReversed, makeEvent(id, "reverse", claims.StatusReversed, 0)},
		{claims.TopicClaimPaid, makeEvent(id, "bill", claims.StatusPaid, 800)},
	} {
		msg := newMsg(mustNewClaimID(t).String(), step.topic, eventBody(t, step.ev))
		if err := c.Handle(ctx, msg); err != nil {
			t.Fatalf("Handle %s: %v", step.topic, err)
		}
		if msg.acked != 1 {
			t.Fatalf("%s acked %d, want 1", step.topic, msg.acked)
		}
	}

	status, _, _ := projected(t, pool, id)
	if status != "reversed" {
		t.Fatalf("status after late paid = %q, want reversed (reversed is terminal)", status)
	}
	if n := inboxRows(t, pool, "remittance-test"); n != 3 {
		t.Fatalf("inbox rows = %d, want 3 (the late paid event is applied as a no-op)", n)
	}
}

// TestHandleReversedBeforePaid checks the out-of-order case where the reversed
// event arrives first. The row is created reversed with billed 0, because the
// reversed event carries zeroed amounts (C3). The paid event that arrives later
// is ignored, so billed stays 0, and settled is 0 too, which satisfies S10 and
// S10b.
func TestHandleReversedBeforePaid(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	ctx := context.Background()
	id := mustNewClaimID(t)

	rev := newMsg(mustNewClaimID(t).String(), claims.TopicClaimReversed,
		eventBody(t, makeEvent(id, "reverse", claims.StatusReversed, 0)))
	if err := c.Handle(ctx, rev); err != nil {
		t.Fatalf("reversed Handle: %v", err)
	}
	status, billed, found := projected(t, pool, id)
	if !found || status != "reversed" || billed != 0 {
		t.Fatalf("after reversed-first: row = %q billed %d found %v, want reversed billed 0", status, billed, found)
	}

	paid := newMsg(mustNewClaimID(t).String(), claims.TopicClaimPaid,
		eventBody(t, makeEvent(id, "bill", claims.StatusPaid, 800)))
	if err := c.Handle(ctx, paid); err != nil {
		t.Fatalf("paid Handle: %v", err)
	}
	status, billed, _ = projected(t, pool, id)
	if status != "reversed" || billed != 0 {
		t.Fatalf("after late paid: row = %q billed %d, want reversed billed 0 (paid ignored)", status, billed)
	}
}

// TestHandleRejectedWritesNoRow checks that a rejected event owes nothing. No
// remit_claims row is created for it, but the message is still applied: the inbox
// row commits and the message is acked, so it is not redelivered.
func TestHandleRejectedWritesNoRow(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	id := mustNewClaimID(t)

	ev := makeEvent(id, "bill", claims.StatusRejected, 0)
	ev.RejectReason = "not_covered"
	msg := newMsg(mustNewClaimID(t).String(), claims.TopicClaimRejected, eventBody(t, ev))
	if err := c.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	if _, _, found := projected(t, pool, id); found {
		t.Fatal("a rejected event created a remit_claims row; nothing is owed")
	}
	if msg.acked != 1 {
		t.Fatalf("acked %d, want 1", msg.acked)
	}
	if n := inboxRows(t, pool, "remittance-test"); n != 1 {
		t.Fatalf("inbox rows = %d, want 1", n)
	}
}

// TestHandleMalformedPayload checks the poison path for a payload that is not
// JSON: no inbox row, no claim row, the message is Termed (not Naked, since the
// same bytes would fail again) and Handle returns the error.
func TestHandleMalformedPayload(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	eventID := mustNewClaimID(t).String()

	msg := newMsg(eventID, claims.TopicClaimPaid, []byte("{not json"))
	err := c.Handle(context.Background(), msg)
	if err == nil {
		t.Fatal("Handle returned nil for a malformed payload")
	}
	if msg.termed != 1 || msg.naked != 0 || msg.acked != 0 {
		t.Fatalf("termed %d naked %d acked %d, want 1 0 0 (poison)", msg.termed, msg.naked, msg.acked)
	}
	if n := inboxRows(t, pool, "remittance-test"); n != 0 {
		t.Fatalf("inbox rows = %d, want 0 (rolled back)", n)
	}
}

// TestHandleMissingMsgID checks that a message without a Nats-Msg-Id header is
// Terminated. Without the event id the inbox cannot record the event, so a
// redelivery could apply it twice, and retrying would never succeed. Handle
// returns nil, the message is not acked or naked, and nothing is written.
func TestHandleMissingMsgID(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	id := mustNewClaimID(t)

	msg := newMsg("", claims.TopicClaimPaid,
		eventBody(t, makeEvent(id, "bill", claims.StatusPaid, 800)))
	msg.headers = nats.Header{}
	if err := c.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if msg.termed != 1 || msg.acked != 0 || msg.naked != 0 {
		t.Fatalf("termed %d acked %d naked %d, want 1 0 0", msg.termed, msg.acked, msg.naked)
	}
	if _, _, found := projected(t, pool, id); found {
		t.Fatal("a message without an event id created a row")
	}
	if n := inboxRows(t, pool, "remittance-test"); n != 0 {
		t.Fatalf("inbox rows = %d, want 0", n)
	}
}

// TestHandleBadMsgIDTerminates checks that a Nats-Msg-Id that is not a uuid
// is terminated, not Naked. The inbox column is uuid, so the insert would
// fail on every redelivery: a poison message.
func TestHandleBadMsgIDTerminates(t *testing.T) {
	pool := consumerPool(t)
	c := newTestConsumer(pool)
	id := mustNewClaimID(t)

	msg := newMsg("not-a-uuid", claims.TopicClaimPaid,
		eventBody(t, makeEvent(id, "bill", claims.StatusPaid, 800)))
	if err := c.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if msg.termed != 1 || msg.acked != 0 || msg.naked != 0 {
		t.Fatalf("termed %d acked %d naked %d, want 1 0 0", msg.termed, msg.acked, msg.naked)
	}
	if _, _, found := projected(t, pool, id); found {
		t.Fatal("a message with a bad event id created a row")
	}
}

// TestNakDelay is a table test of the Nak delay: it starts at the base, doubles
// with each delivery and stops at the cap.
func TestNakDelay(t *testing.T) {
	c := newTestConsumer(nil).WithLimits(Limits{
		NakBaseDelay: time.Second, NakMaxDelay: 10 * time.Second,
	})
	tests := []struct {
		delivered uint64
		want      time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{5, 10 * time.Second},
		{60, 10 * time.Second}, // far past the cap: no overflow
	}
	for _, tc := range tests {
		if got := c.nakDelay(tc.delivered); got != tc.want {
			t.Errorf("nakDelay(%d) = %s, want %s", tc.delivered, got, tc.want)
		}
	}
}

// TestLimitsValidate is a table test of the checks Run makes on the limits,
func TestLimitsValidate(t *testing.T) {
	ok := Limits{BackOff: []time.Duration{time.Second}, NakBaseDelay: time.Millisecond, NakMaxDelay: time.Second}
	tests := []struct {
		name    string
		mutate  func(l *Limits)
		wantErr bool
	}{
		{"valid", func(l *Limits) {}, false},
		{"defaults", func(l *Limits) { *l = DefaultLimits() }, false},
		{"empty backoff", func(l *Limits) { l.BackOff = nil }, false},
		{"zero base delay", func(l *Limits) { l.NakBaseDelay = 0 }, true},
		{"cap below base", func(l *Limits) { l.NakMaxDelay = time.Microsecond }, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			l := ok
			tc.mutate(&l)
			if err := l.validate(); (err != nil) != tc.wantErr {
				t.Fatalf("validate() = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

// captureLogger returns a logger that writes into the returned buffer, so a test
// can read what the consumer logged.
func captureLogger() (*slog.Logger, *syncBuf) {
	b := &syncBuf{}
	return slog.New(slog.NewTextHandler(b, nil)), b
}

// syncBuf is a bytes.Buffer safe for the logger and the test to use from
// different goroutines.
type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p under the lock.
func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String returns what was written so far.
func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestHandlePoisonTermsAtOnce is a table test of payloads that can never apply.
// Each is Termed on the first delivery with the dead-letter error log, is never
// Naked, and leaves no inbox row. The pool is nil-safe here because validation
// runs before any transaction.
func TestHandlePoisonTermsAtOnce(t *testing.T) {
	good := makeEvent(ClaimID{1}, "bill", claims.StatusPaid, 800)
	mutate := func(f func(e *claims.ClaimEvent)) []byte {
		e := good
		f(&e)
		return eventBody(t, e)
	}
	tests := []struct {
		name    string
		subject string
		body    []byte
	}{
		{"not json", claims.TopicClaimPaid, []byte("{not json")},
		{"claim id not a uuid", claims.TopicClaimPaid, mutate(func(e *claims.ClaimEvent) { e.ClaimID = "nope" })},
		{"bad service date", claims.TopicClaimPaid, mutate(func(e *claims.ClaimEvent) { e.ServiceDate = "03/01/2026" })},
		{"empty member", claims.TopicClaimPaid, mutate(func(e *claims.ClaimEvent) { e.MemberID = "" })},
		{"status mismatch", claims.TopicClaimPaid, mutate(func(e *claims.ClaimEvent) { e.Status = claims.StatusReversed })},
		{"unknown status", claims.TopicClaimReversed, mutate(func(e *claims.ClaimEvent) { e.Status = "weird" })},
		{"negative plan paid", claims.TopicClaimPaid, mutate(func(e *claims.ClaimEvent) { e.PlanPaid = -1 })},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := consumerPool(t)
			logger, logs := captureLogger()
			c := NewConsumer(pool, nil, "CLAIMS", "remittance-test", logger)
			eventID := mustNewClaimID(t).String()

			msg := newMsg(eventID, tc.subject, tc.body)
			msg.delivered = 1
			if err := c.Handle(context.Background(), msg); err == nil {
				t.Fatal("Handle returned nil for a poison payload")
			}
			if msg.termed != 1 || msg.naked != 0 || msg.acked != 0 {
				t.Fatalf("termed %d naked %d acked %d, want 1 0 0", msg.termed, msg.naked, msg.acked)
			}
			out := logs.String()
			for _, want := range []string{"level=ERROR", "dead-lettered", "subject=" + tc.subject, "stream_seq=42", "event_id=" + eventID, "deliveries=1", "err="} {
				if !strings.Contains(out, want) {
					t.Errorf("log %q is missing %q", out, want)
				}
			}
			if n := inboxRows(t, pool, "remittance-test"); n != 0 {
				t.Fatalf("inbox rows = %d, want 0", n)
			}
		})
	}
}

// TestHandleTransientNeverGivesUp makes the database unreachable, so Begin fails
// after the payload passed validation. That is a transient failure: every
// delivery, including the 50th, is Naked with a delay that grows and then stays
// at the cap, and is never Termed and never logged as dead-lettered (S6).
func TestHandleTransientNeverGivesUp(t *testing.T) {
	// A pool to a closed port: it builds lazily and every Begin fails.
	pool, err := pgxpool.New(context.Background(), "postgres://postgres@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	logger, logs := captureLogger()
	c := NewConsumer(pool, nil, "CLAIMS", "remittance-test", logger).WithLimits(Limits{
		NakBaseDelay: time.Second, NakMaxDelay: 8 * time.Second,
	})
	eventID := mustNewClaimID(t).String()
	body := eventBody(t, makeEvent(mustNewClaimID(t), "bill", claims.StatusPaid, 800))

	var prev time.Duration
	for _, n := range []uint64{1, 2, 3, 4, 5, 20, 50, 1000} {
		msg := newMsg(eventID, claims.TopicClaimPaid, body)
		msg.delivered = n
		if err := c.Handle(context.Background(), msg); err == nil {
			t.Fatalf("delivery %d: Handle returned nil with the database down", n)
		}
		if msg.termed != 0 || msg.acked != 0 || msg.naked != 1 || len(msg.delays) != 1 {
			t.Fatalf("delivery %d: termed %d acked %d naked %d, want one delayed nak", n, msg.termed, msg.acked, msg.naked)
		}
		d := msg.delays[0]
		if d < prev || d > 8*time.Second {
			t.Fatalf("delivery %d: delay %s after %s, want non-decreasing and <= 8s", n, d, prev)
		}
		prev = d
	}
	if prev != 8*time.Second {
		t.Fatalf("final delay = %s, want the 8s cap", prev)
	}
	if strings.Contains(logs.String(), "dead-lettered") {
		t.Fatal("a transient failure was logged as dead-lettered")
	}
}

// TestRunRejectsBadBatch checks that Run refuses a batch size that is not
// positive before it touches the broker, so a bad config fails at start.
func TestRunRejectsBadBatch(t *testing.T) {
	c := newTestConsumer(nil)
	if err := c.Run(context.Background(), 0); err == nil {
		t.Fatal("Run with batch 0 returned nil")
	}
}

// TestConsumerRunNATS runs the real pull loop against a JetStream stream. It
// publishes two paid events through the outbox sink, runs Consumer.Run for three
// seconds and checks that both rows exist and the inbox has two rows. It then
// publishes the same event id again, runs the consumer again and checks that
// nothing changed. The stream is created for this test with a random name under
// the claims subject, so it does not touch the real CLAIMS stream.
func TestConsumerRunNATS(t *testing.T) {
	url := os.Getenv("SIGNA_TEST_NATS_URL")
	if url == "" {
		t.Skip("set SIGNA_TEST_NATS_URL to run this test")
	}
	pool := consumerPool(t)
	ctx := context.Background()

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect to NATS at %s: %v", url, err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}

	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	// The consumer filter is fixed at claims.claim.>, and one NATS server lets
	// only one stream own a subject. So the test shares whatever stream owns
	// the claims subjects (the real CLAIMS stream when a claims binary or an
	// earlier test created it) and creates CLAIMS itself otherwise. It never
	// purges the stream; it uses its own durable name and asserts only on the
	// claim and event ids it created, so leftovers from other runs do not
	// matter.
	stream, err := js.StreamNameBySubject(ctx, "claims.claim.paid")
	if err != nil {
		stream = "CLAIMS"
		if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
			Name:       stream,
			Subjects:   []string{"claims.>"},
			Storage:    jetstream.FileStorage,
			Duplicates: 2 * time.Minute,
		}); err != nil {
			t.Fatalf("create stream %s: %v", stream, err)
		}
	}
	durable := "remittance_test_" + hex.EncodeToString(b[:])
	t.Cleanup(func() { _ = js.DeleteConsumer(context.Background(), stream, durable) })

	sink := outbox.NewJetStreamSink(js)
	publish := func(eventID string, topic string, id ClaimID, planPaid int64) {
		t.Helper()
		if err := sink.Publish(ctx, outbox.Event{
			EventID:     eventID,
			Topic:       topic,
			AggregateID: id.String(),
			Payload:     eventBody(t, makeEvent(id, "bill", claims.StatusPaid, planPaid)),
		}); err != nil {
			t.Fatalf("publish %s: %v", eventID, err)
		}
	}

	idA, idB := mustNewClaimID(t), mustNewClaimID(t)
	evA, evB := mustNewClaimID(t).String(), mustNewClaimID(t).String()
	publish(evA, claims.TopicClaimPaid, idA, 800)
	publish(evB, claims.TopicClaimPaid, idB, 500)

	c := NewConsumer(pool, js, stream, durable, quietLogger())

	// runFor runs the consumer for three seconds. Run returns the context error
	// when its deadline passes, which is the normal way out of the loop.
	runFor := func() {
		t.Helper()
		runCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := c.Run(runCtx, 10); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run returned %v, want context deadline exceeded", err)
		}
	}
	runFor()

	if _, billed, found := projected(t, pool, idA); !found || billed != 800 {
		t.Fatalf("claim A: found %v billed %d, want billed 800", found, billed)
	}
	if _, billed, found := projected(t, pool, idB); !found || billed != 500 {
		t.Fatalf("claim B: found %v billed %d, want billed 500", found, billed)
	}
	if n := inboxRowsFor(t, pool, durable, evA, evB); n != 2 {
		t.Fatalf("inbox rows after first run = %d, want 2", n)
	}

	// The same event id again. The broker drops the duplicate by Nats-Msg-Id, and
	// the inbox would drop it too. Either way the state must not change.
	publish(evA, claims.TopicClaimPaid, idA, 800)
	runFor()
	if n := inboxRowsFor(t, pool, durable, evA, evB); n != 2 {
		t.Fatalf("inbox rows after duplicate = %d, want 2 (S6b)", n)
	}
	if _, billed, _ := projected(t, pool, idA); billed != 800 {
		t.Fatalf("claim A billed after duplicate = %d, want 800", billed)
	}
}

// inboxRowsFor counts inbox rows for consumer limited to the given event ids,
// so events left in a shared stream by other runs are not counted.
func inboxRowsFor(t *testing.T, pool *pgxpool.Pool, consumer string, eventIDs ...string) int {
	t.Helper()
	var n int
	err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM inbox WHERE consumer = $1 AND event_id::text = ANY($2)`,
		consumer, eventIDs).Scan(&n)
	if err != nil {
		t.Fatalf("count inbox rows: %v", err)
	}
	return n
}

// TestConsumerPoisonMessageNATS runs the real pull loop against a poison message
// (a payload that is not JSON). It must be delivered exactly once and Termed with
// a dead-letter log line, with nothing pending afterwards, even though the
// consumer has no MaxDeliver. The message is removed from the shared stream at
// the end.
func TestConsumerPoisonMessageNATS(t *testing.T) {
	url := os.Getenv("SIGNA_TEST_NATS_URL")
	if url == "" {
		t.Skip("set SIGNA_TEST_NATS_URL to run this test")
	}
	pool := consumerPool(t)
	ctx := context.Background()

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect to NATS at %s: %v", url, err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}

	// Share the stream that owns the claims subjects, as TestConsumerRunNATS does.
	stream, err := js.StreamNameBySubject(ctx, "claims.claim.paid")
	if err != nil {
		stream = "CLAIMS"
		if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
			Name:       stream,
			Subjects:   []string{"claims.>"},
			Storage:    jetstream.FileStorage,
			Duplicates: 2 * time.Minute,
		}); err != nil {
			t.Fatalf("create stream %s: %v", stream, err)
		}
	}
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	durable := "remittance_poison_" + hex.EncodeToString(b[:])
	t.Cleanup(func() { _ = js.DeleteConsumer(context.Background(), stream, durable) })

	// The payload is not JSON, so ApplyClaimEvent fails on every delivery. The
	// message id is a valid uuid, so Handle does not Term it as unidentifiable.
	eventID := mustNewClaimID(t).String()
	// It is published with js.PublishMsg, not the outbox sink, because the test
	// needs the stream sequence from the PubAck to delete the message afterwards.
	pub := nats.NewMsg(claims.TopicClaimPaid)
	pub.Header.Set("Nats-Msg-Id", eventID)
	pub.Data = []byte("{not json")
	ack, err := js.PublishMsg(ctx, pub)
	if err != nil {
		t.Fatalf("publish poison message: %v", err)
	}
	t.Cleanup(func() {
		if st, err := js.Stream(context.Background(), stream); err == nil {
			_ = st.DeleteMsg(context.Background(), ack.Sequence)
		}
	})

	logger, logs := captureLogger()
	limits := Limits{
		BackOff:      []time.Duration{300 * time.Millisecond, 600 * time.Millisecond},
		NakBaseDelay: 50 * time.Millisecond,
		NakMaxDelay:  200 * time.Millisecond,
	}
	c := NewConsumer(pool, js, stream, durable, logger).WithLimits(limits)

	runCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	if err := c.Run(runCtx, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run returned %v, want context deadline exceeded", err)
	}

	out := logs.String()
	if n := strings.Count(out, "message not applied"); n != 1 {
		t.Errorf("deliveries = %d, want exactly 1\n%s", n, out)
	}
	if n := strings.Count(out, "dead-lettered"); n != 1 {
		t.Errorf("dead-letter log lines = %d, want 1\n%s", n, out)
	}
	if !strings.Contains(out, "event_id="+eventID) {
		t.Errorf("dead-letter log does not name event %s\n%s", eventID, out)
	}

	cons, err := js.Consumer(ctx, stream, durable)
	if err != nil {
		t.Fatalf("consumer lookup: %v", err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	if info.NumAckPending != 0 {
		t.Errorf("ack pending = %d, want 0 after Term", info.NumAckPending)
	}
	if info.Config.MaxDeliver > 0 {
		t.Errorf("server MaxDeliver = %d, want unlimited", info.Config.MaxDeliver)
	}
	if len(info.Config.BackOff) != 2 {
		t.Errorf("server BackOff = %v, want the 2 configured intervals", info.Config.BackOff)
	}
	if n := inboxRowsFor(t, pool, durable, eventID); n != 0 {
		t.Errorf("inbox rows for poison event = %d, want 0", n)
	}
}
