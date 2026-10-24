package checkout

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/wonbyte/signa/internal/claims"
	"github.com/wonbyte/signa/internal/payments"
	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
	"github.com/wonbyte/signa/internal/testdb"
)

// This file is the end-to-end test of the checkout saga. It starts the REAL
// payments and claims gRPC servers in this process, over bufconn, with their
// own databases, and runs the REAL checkout runner and HTTP edge against them.
// Nothing is faked: a checkout is created over HTTP, the saga moves through the
// real services, and the result is checked in all three databases.
//
// It skips unless SIGNA_TEST_PAYMENTS_DSN, SIGNA_TEST_CLAIMS_DSN and
// SIGNA_TEST_CHECKOUT_DSN are set. Each service has its own database, so
// the checks across services read three separate databases.
//
// The rules checked here are S7 (a running saga ends in done or compensated)
// and S8 (compensated means every step is undone at its service, and no money
// is left on hold and no claim is left paid).

// e2eNDC and e2eDate are the fill every e2e scenario bills. They are the same
// values the claims tests use, so the claims rules apply unchanged.
const (
	e2eNDC  = "00002-3228-30"
	e2eDate = "2024-05-01"
	// e2eCost is the full price of the fill. With copay 1000 the split is patient
	// 1000 and plan 1500 (rule C1).
	e2eCost = int64(2500)
	// e2eCopay is the copay of member m1.
	e2eCopay = int64(1000)
	// e2ePlanPaid is what the plan pays on the fill: cost minus copay.
	e2ePlanPaid = e2eCost - e2eCopay
)

// e2eEnv is one scenario's world: the three databases, the two real gRPC
// services, the real runner, and the real HTTP edge. A fresh env per scenario
// means a fresh, empty set of tables.
type e2eEnv struct {
	// t is the test the env belongs to. Helpers fail through it.
	t *testing.T
	// payPool is the payments database. Its ledger and holds are read directly.
	payPool *pgxpool.Pool
	// claimPool is the claims database. Its claims rows are read directly.
	claimPool *pgxpool.Pool
	// coPool is the checkout database. Its checkout rows are the saga state.
	coPool *pgxpool.Pool
	// store reads checkout rows through the same code the HTTP edge uses.
	store *Store
	// runner moves the sagas forward, the same as the binary does on each tick.
	runner *Runner
	// srv is the HTTP API. Checkouts are created through it, as a client would.
	srv *httptest.Server
}

// newE2EEnv starts the whole stack for one scenario. It empties the three
// databases, seeds the members, starts the real payments and claims gRPC
// servers on bufconn, and wires the real runner and HTTP edge to them. The kick
// is nil: each scenario drives the saga itself, so the order of steps is
// deterministic.
func newE2EEnv(t *testing.T) *e2eEnv {
	t.Helper()

	// Each service has its own pool and its own truncate list. The lists match
	// the ones the service's own tests use, so no table is left with rows from an
	// earlier scenario.
	payPool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
	claimPool := testdb.Pool(t, "claims", "claims", "members", "idempotency_keys", "outbox", "inbox")
	coPool := testdb.Pool(t, "checkout", "checkouts", "outbox", "inbox")

	// Seed the members with raw SQL, the same values as the claims tests use for
	// m1. m1 is active with copay 1000 and covered from 2020-01-01 with no end date.
	// m2 is the same but inactive, so the member_inactive path can be tested.
	seedSQL := `INSERT INTO members (member_id, plan_id, active, copay_minor, coverage_start, coverage_end)
	            VALUES ($1, $2, $3, $4, $5, NULL)`
	for _, m := range []struct {
		id     string
		active bool
	}{{"m1", true}, {"m2", false}} {
		if _, err := claimPool.Exec(context.Background(), seedSQL, m.id, "plan-a", m.active, e2eCopay, "2020-01-01"); err != nil {
			t.Fatalf("seed member %s: %v", m.id, err)
		}
	}

	// The real services, each on its own bufconn listener. Registration is the same
	// as in the binaries: the service and nothing else is needed for the saga.
	payConn := e2eBufConn(t, func(gs *grpc.Server) {
		paymentsv1.RegisterPaymentsServiceServer(gs, payments.NewServer(payments.NewService(payPool, time.Hour), payPool))
	})
	claimConn := e2eBufConn(t, func(gs *grpc.Server) {
		claimsv1.RegisterClaimsServiceServer(gs, claims.NewServer(claims.NewService(claimPool, time.Hour), claimPool))
	})

	// Discard the logs. A scenario that expects a refusal would otherwise flood the
	// test output, and the test checks the database state, not the logs.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := NewRunner(coPool, Clients{
		Payments: paymentsv1.NewPaymentsServiceClient(payConn),
		Claims:   claimsv1.NewClaimsServiceClient(claimConn),
	}, 10, 2*time.Second, logger)

	store := NewStore(coPool)
	srv := httptest.NewServer(NewHandler(store, nil, time.Minute, logger).Routes())
	t.Cleanup(srv.Close)

	return &e2eEnv{t: t, payPool: payPool, claimPool: claimPool, coPool: coPool, store: store, runner: runner, srv: srv}
}

// e2eBufConn starts a gRPC server on a bufconn listener, registers services on
// it through register, and returns a client connection to it. The server and the
// connection are closed when the test ends. This is the same pattern as the
// service tests, with the register function left to the caller.
func e2eBufConn(t *testing.T, register func(gs *grpc.Server)) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	register(gs)
	go func() { _ = gs.Serve(lis) }()
	// Cleanups run last-in first-out, so the connection closes before Stop.
	t.Cleanup(gs.Stop)

	// The target is a placeholder. The dialer ignores it and always connects to the
	// bufconn listener, so no TCP port is opened.
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("e2eBufConn: grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// e2ePost creates a checkout over HTTP with key and the given member. It returns
// the status and the parsed body. The body is the same fill for every case, so
// only the member and the key change between scenarios.
func (e *e2eEnv) e2ePost(key, member string) (int, checkoutResponse) {
	e.t.Helper()
	body := `{"member_id":"` + member + `","ndc":"` + e2eNDC + `","quantity":30,"service_date":"` + e2eDate + `","ingredient_cost_minor":2500}`
	req, err := http.NewRequest(http.MethodPost, e.srv.URL+"/v1/checkouts", strings.NewReader(body))
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.srv.Client().Do(req)
	if err != nil {
		e.t.Fatalf("POST /v1/checkouts: %v", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatalf("read body: %v", err)
	}
	var c checkoutResponse
	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(raw, &c); err != nil {
			e.t.Fatalf("decode checkout: %v (body %s)", err, raw)
		}
	}
	return resp.StatusCode, c
}

// e2eDriveUntil runs the runner until the checkout reaches want, then returns
// the stored row. It fails the test if the saga reaches a different terminal
// state (so a checkout that compensates when it should be done fails at once,
// with the reason), or if it is not there after 5 seconds. This is the S7
// liveness check: a running saga must end, and a bounded wait proves it.
func (e *e2eEnv) e2eDriveUntil(id CheckoutID, want State) *Checkout {
	e.t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	for {
		co, err := e.store.Get(ctx, id)
		if err != nil {
			e.t.Fatalf("store.Get(%s): %v", id, err)
		}
		if co.State == want {
			return co
		}
		// A terminal state other than the wanted one can never change again, so
		// stop now and show why the saga ended where it did.
		if co.State == StateDone || co.State == StateCompensated {
			e.t.Fatalf("checkout %s ended in %s, want %s (failure_reason %s)",
				id, co.State, want, e2eStr(co.FailureReason))
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("checkout %s still %s after 5s, want %s", id, co.State, want)
		}
		if _, err := e.runner.RunOnce(ctx); err != nil {
			e.t.Fatalf("RunOnce: %v", err)
		}
		// A short pause keeps the loop from spinning on the database while a
		// backoff holds the saga back.
		time.Sleep(10 * time.Millisecond)
	}
}

// e2eAdvanceUntil calls Advance one step at a time until pred holds, up to max
// calls. Advance moves one checkout by one step, so the scenarios that need to
// stop between steps can do so. It fails the test if pred never holds.
func (e *e2eEnv) e2eAdvanceUntil(id CheckoutID, max int, pred func(*Checkout) bool) *Checkout {
	e.t.Helper()
	ctx := context.Background()
	for i := 0; i < max; i++ {
		co, err := e.runner.Advance(ctx, id)
		if err != nil {
			e.t.Fatalf("Advance(%s): %v", id, err)
		}
		if pred(co) {
			return co
		}
	}
	e.t.Fatalf("checkout %s: condition not met after %d advances", id, max)
	return nil
}

// e2eCount runs a COUNT query on pool and returns the result. It fails the test
// on a query error, so a bad query cannot look like a zero count.
func (e *e2eEnv) e2eCount(pool *pgxpool.Pool, query string, args ...any) int {
	e.t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		e.t.Fatalf("count %q: %v", query, err)
	}
	return n
}

// e2eStr returns the value of a nullable string, or "<nil>" when it is unset.
// It keeps the failure messages readable.
func e2eStr(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

// e2eSettled checks the S8 record-level rule for a compensated checkout. Every
// step must be undone and nothing may be left produced. The checkout row's CHECK
// constraint enforces the step part, and this checks the values too.
func (e *e2eEnv) e2eSettled(co *Checkout) {
	e.t.Helper()
	if co.BillStep != StepUndone || co.AuthorizeStep != StepUndone || co.CaptureStep != StepUndone {
		e.t.Fatalf("steps = bill %s authorize %s capture %s, want all undone (S8)",
			co.BillStep, co.AuthorizeStep, co.CaptureStep)
	}
}

// TestE2EHappy runs the full saga for a covered member: bill, authorize and
// capture all succeed. It checks the result in each service's own database,
// because the S8 and money rules only mean something across all three.
func TestE2EHappy(t *testing.T) {
	e := newE2EEnv(t)

	status, created := e.e2ePost("e2e-happy", "m1")
	if status != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202", status)
	}
	id, err := ParseCheckoutID(created.ID)
	if err != nil {
		t.Fatalf("parse id: %v", err)
	}

	co := e.e2eDriveUntil(id, StateDone)
	if co.BillStep != StepDone || co.AuthorizeStep != StepDone || co.CaptureStep != StepDone {
		t.Fatalf("steps = bill %s authorize %s capture %s, want all done",
			co.BillStep, co.AuthorizeStep, co.CaptureStep)
	}
	if co.ClaimID == nil || co.PaymentID == nil {
		t.Fatalf("claim_id %s payment_id %s, want both set", e2eStr(co.ClaimID), e2eStr(co.PaymentID))
	}
	if co.PatientPay == nil || *co.PatientPay != e2eCopay {
		t.Fatalf("patient_pay_minor = %v, want %d", co.PatientPay, e2eCopay)
	}

	// The claims database: exactly one paid claim, split as the copay rule says.
	if n := e.e2eCount(e.claimPool, `SELECT count(*) FROM claims WHERE status = 'paid'`); n != 1 {
		t.Fatalf("paid claims = %d, want 1", n)
	}
	var claimStatus string
	var patientPay, planPaid int64
	if err := e.claimPool.QueryRow(context.Background(),
		`SELECT status, patient_pay_minor, plan_paid_minor FROM claims WHERE id = $1`, *co.ClaimID,
	).Scan(&claimStatus, &patientPay, &planPaid); err != nil {
		t.Fatalf("read claim: %v", err)
	}
	if claimStatus != "paid" || patientPay != e2eCopay || planPaid != e2ePlanPaid {
		t.Fatalf("claim = %s patient %d plan %d, want paid %d %d", claimStatus, patientPay, planPaid, e2eCopay, e2ePlanPaid)
	}

	// The payments database: one payment, captured for the copay, and the ledger
	// shows the money moved from the patient to the pharmacy with nothing on hold.
	if n := e.e2eCount(e.payPool, `SELECT count(*) FROM payments`); n != 1 {
		t.Fatalf("payments rows = %d, want 1", n)
	}
	var payStatus string
	var captured int64
	if err := e.payPool.QueryRow(context.Background(),
		`SELECT status, captured FROM payments WHERE id = $1`, *co.PaymentID,
	).Scan(&payStatus, &captured); err != nil {
		t.Fatalf("read payment: %v", err)
	}
	if payStatus != "captured" || captured != e2eCopay {
		t.Fatalf("payment = %s captured %d, want captured %d", payStatus, captured, e2eCopay)
	}
	pid, err := payments.ParsePaymentID(*co.PaymentID)
	if err != nil {
		t.Fatalf("parse payment id: %v", err)
	}
	bal, err := payments.Balances(context.Background(), e.payPool, pid)
	if err != nil {
		t.Fatalf("Balances: %v", err)
	}
	if bal[payments.AccountHold] != 0 || bal[payments.AccountPharmacy] != e2eCopay || bal[payments.AccountPatient] != -e2eCopay {
		t.Fatalf("balances = hold %d pharmacy %d patient %d, want 0 %d %d",
			bal[payments.AccountHold], bal[payments.AccountPharmacy], bal[payments.AccountPatient], e2eCopay, -e2eCopay)
	}

	// The HTTP read of the same checkout shows the finished state the client sees.
	resp, err := e.srv.Client().Get(e.srv.URL + "/v1/checkouts/" + created.ID)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	var got checkoutResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode GET: %v", err)
	}
	if got.State != "done" || got.PatientPayMinor == nil || *got.PatientPayMinor != e2eCopay {
		t.Fatalf("GET = state %s patient_pay %v, want done %d", got.State, got.PatientPayMinor, e2eCopay)
	}
}

// TestE2ENotCovered starts a checkout for a member the claims service refuses:
// one that does not exist, and one that is inactive. The bill is refused, so the
// saga compensates with the claims reason. Nothing reached payments, so the
// payments database must hold no row for the checkout (S8: nothing to undo was
// done).
func TestE2ENotCovered(t *testing.T) {
	cases := []struct {
		name   string
		member string
		reason string
	}{
		{name: "unknown member", member: "m-unknown", reason: "member_not_found"},
		{name: "inactive member", member: "m2", reason: "member_inactive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newE2EEnv(t)

			status, created := e.e2ePost("e2e-not-covered-"+tc.member, tc.member)
			if status != http.StatusAccepted {
				t.Fatalf("POST status = %d, want 202", status)
			}
			id, err := ParseCheckoutID(created.ID)
			if err != nil {
				t.Fatalf("parse id: %v", err)
			}

			co := e.e2eDriveUntil(id, StateCompensated)
			if co.FailureReason == nil || *co.FailureReason != tc.reason {
				t.Fatalf("failure_reason = %s, want %s", e2eStr(co.FailureReason), tc.reason)
			}
			e.e2eSettled(co)
			if co.PaymentID != nil {
				t.Fatalf("payment_id = %s, want nil: no authorize was attempted", *co.PaymentID)
			}

			// S8 across services: payments has nothing, and claims has nothing paid.
			if n := e.e2eCount(e.payPool, `SELECT count(*) FROM payments`); n != 0 {
				t.Fatalf("payments rows = %d, want 0", n)
			}
			if n := e.e2eCount(e.claimPool, `SELECT count(*) FROM claims WHERE status = 'paid'`); n != 0 {
				t.Fatalf("paid claims = %d, want 0", n)
			}
		})
	}
}

// TestE2ECaptureFailsCompensates is the S8 test with money on the line. The
// checkout is driven one step at a time. After the hold is placed, the hold
// expiry is moved into the past, so the capture is refused with hold_expired. The
// saga must then undo the hold and the claim. The test checks that no money is
// left on hold and no claim is left paid, in each service's own database.
func TestE2ECaptureFailsCompensates(t *testing.T) {
	e := newE2EEnv(t)

	status, created := e.e2ePost("e2e-capture-fails", "m1")
	if status != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202", status)
	}
	id, err := ParseCheckoutID(created.ID)
	if err != nil {
		t.Fatalf("parse id: %v", err)
	}

	// Advance until the hold is placed. The capture step is still pending here, so
	// the next step is the one that fails.
	co := e.e2eAdvanceUntil(id, 10, func(c *Checkout) bool { return c.AuthorizeStep == StepDone })
	if co.CaptureStep != StepPending {
		t.Fatalf("capture_step = %s before the capture, want pending", co.CaptureStep)
	}
	if co.PaymentID == nil || co.ClaimID == nil {
		t.Fatalf("payment_id %s claim_id %s, want both set before the capture", e2eStr(co.PaymentID), e2eStr(co.ClaimID))
	}

	// Push the hold past its expiry. Capture checks expires_at against now() with
	// the row locked (S9b), so the capture is refused. The sweeper is not running
	// in this test, so the row stays "authorized" with the hold still open, which
	// is exactly the state the saga has to undo.
	if _, err := e.payPool.Exec(context.Background(),
		`UPDATE payments SET expires_at = now() - interval '1 second' WHERE id = $1`, *co.PaymentID); err != nil {
		t.Fatalf("expire hold: %v", err)
	}

	// The capture is refused, the saga starts compensating, and it runs until both
	// the hold and the claim are undone.
	co = e.e2eAdvanceUntil(id, 20, func(c *Checkout) bool { return c.State == StateCompensated })
	if co.FailureReason == nil || *co.FailureReason != "hold_expired" {
		t.Fatalf("failure_reason = %s, want hold_expired", e2eStr(co.FailureReason))
	}
	e.e2eSettled(co)

	// S8 in payments: the hold was released in full and nothing is captured. The
	// payment row is voided, and the hold balance is zero.
	var payStatus string
	var released, captured, authorized int64
	if err := e.payPool.QueryRow(context.Background(),
		`SELECT status, released, captured, authorized FROM payments WHERE id = $1`, *co.PaymentID,
	).Scan(&payStatus, &released, &captured, &authorized); err != nil {
		t.Fatalf("read payment: %v", err)
	}
	if payStatus != "voided" || captured != 0 || released != authorized {
		t.Fatalf("payment = %s authorized %d captured %d released %d, want voided with the whole hold released",
			payStatus, authorized, captured, released)
	}
	pid, err := payments.ParsePaymentID(*co.PaymentID)
	if err != nil {
		t.Fatalf("parse payment id: %v", err)
	}
	bal, err := payments.Balances(context.Background(), e.payPool, pid)
	if err != nil {
		t.Fatalf("Balances: %v", err)
	}
	if bal[payments.AccountHold] != 0 {
		t.Fatalf("hold balance = %d after compensation, want 0 (S8: no money left on hold)", bal[payments.AccountHold])
	}
	if bal[payments.AccountPatient] != 0 || bal[payments.AccountPharmacy] != 0 {
		t.Fatalf("balances patient %d pharmacy %d, want 0 and 0 (the copay went back in full)",
			bal[payments.AccountPatient], bal[payments.AccountPharmacy])
	}

	// S8 in claims: the claim is reversed with its amounts zeroed (C3), and no paid
	// claim is left for the member.
	var claimStatus string
	var patientPay, planPaid int64
	if err := e.claimPool.QueryRow(context.Background(),
		`SELECT status, patient_pay_minor, plan_paid_minor FROM claims WHERE id = $1`, *co.ClaimID,
	).Scan(&claimStatus, &patientPay, &planPaid); err != nil {
		t.Fatalf("read claim: %v", err)
	}
	if claimStatus != "reversed" || patientPay != 0 || planPaid != 0 {
		t.Fatalf("claim = %s patient %d plan %d, want reversed 0 0 (S8: no claim left paid)", claimStatus, patientPay, planPaid)
	}
	if n := e.e2eCount(e.claimPool, `SELECT count(*) FROM claims WHERE status = 'paid' AND member_id = 'm1'`); n != 0 {
		t.Fatalf("paid claims for m1 = %d, want 0 (S8)", n)
	}
}

// TestE2EDuplicatePOST sends the same Idempotency-Key twice. The second request
// must return the same checkout (200, not 202), and the whole system must end with
// one saga, one claim and one payment. Extra runner passes after the saga is done
// must not add anything (S1 across the saga and the services).
func TestE2EDuplicatePOST(t *testing.T) {
	e := newE2EEnv(t)

	first, a := e.e2ePost("e2e-dup", "m1")
	second, b := e.e2ePost("e2e-dup", "m1")
	if first != http.StatusAccepted {
		t.Fatalf("first POST status = %d, want 202", first)
	}
	if second != http.StatusOK {
		t.Fatalf("second POST status = %d, want 200", second)
	}
	if a.ID != b.ID {
		t.Fatalf("second POST id = %s, want %s", b.ID, a.ID)
	}
	id, err := ParseCheckoutID(a.ID)
	if err != nil {
		t.Fatalf("parse id: %v", err)
	}
	e.e2eDriveUntil(id, StateDone)

	// A few more passes after done must change nothing.
	for i := 0; i < 3; i++ {
		if _, err := e.runner.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce after done: %v", err)
		}
	}

	if n := e.e2eCount(e.coPool, `SELECT count(*) FROM checkouts`); n != 1 {
		t.Fatalf("checkout rows = %d, want 1", n)
	}
	if n := e.e2eCount(e.claimPool, `SELECT count(*) FROM claims`); n != 1 {
		t.Fatalf("claims rows = %d, want 1", n)
	}
	if n := e.e2eCount(e.payPool, `SELECT count(*) FROM payments`); n != 1 {
		t.Fatalf("payments rows = %d, want 1", n)
	}
}

// TestE2EDuplicateFill starts two checkouts for the same member, drug and date,
// with different keys. The first is paid. The second is the same fill billed
// again, so the claims service refuses it as a duplicate (C4). The saga must
// compensate with duplicate_fill, and the second checkout must have no payment at
// all: the bill failed first, so no hold was ever placed.
func TestE2EDuplicateFill(t *testing.T) {
	e := newE2EEnv(t)

	_, first := e.e2ePost("e2e-fill-first", "m1")
	firstID, err := ParseCheckoutID(first.ID)
	if err != nil {
		t.Fatalf("parse first id: %v", err)
	}
	if done := e.e2eDriveUntil(firstID, StateDone); done.PaymentID == nil {
		t.Fatal("first checkout is done but has no payment_id")
	}

	_, second := e.e2ePost("e2e-fill-second", "m1")
	secondID, err := ParseCheckoutID(second.ID)
	if err != nil {
		t.Fatalf("parse second id: %v", err)
	}
	co := e.e2eDriveUntil(secondID, StateCompensated)
	if co.FailureReason == nil || *co.FailureReason != "duplicate_fill" {
		t.Fatalf("second failure_reason = %s, want duplicate_fill (C4)", e2eStr(co.FailureReason))
	}
	e.e2eSettled(co)
	if co.PaymentID != nil {
		t.Fatalf("second payment_id = %s, want nil: the bill was refused first", *co.PaymentID)
	}

	// Only the first checkout reached payments, and only the first is paid.
	if n := e.e2eCount(e.payPool, `SELECT count(*) FROM payments`); n != 1 {
		t.Fatalf("payments rows = %d, want 1 (the first checkout only)", n)
	}
	if n := e.e2eCount(e.claimPool, `SELECT count(*) FROM claims WHERE status = 'paid'`); n != 1 {
		t.Fatalf("paid claims = %d, want 1 (C4)", n)
	}
}
