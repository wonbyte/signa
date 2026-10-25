package payments

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
	"github.com/wonbyte/signa/internal/testdb"
)

// These are integration tests for the Service operations. They run against
// real Postgres through testdb.Pool, so they skip unless the DSN environment
// variable is set. They check rules S1, S3b, S4 and S9b from spec/README.md.

// svcPool returns a migrated test pool with the payment tables emptied, so
// every test starts from no payments and no keys.
func svcPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys")
}

// svcTxnRows counts the ledger rows written under one txn id. The txn id is the
// idempotency key of the request, so the count shows whether that request
// wrote anything.
func svcTxnRows(t testing.TB, pool *pgxpool.Pool, txn string) int64 {
	t.Helper()
	var n int64
	err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM ledger_entries WHERE txn_id = $1`, txn).Scan(&n)
	if err != nil {
		t.Fatalf("count ledger rows for %q: %v", txn, err)
	}
	return n
}

// svcKeyRows counts the idempotency rows for one key. Zero means the key was
// never claimed, which is what a Go-side input error must leave behind.
func svcKeyRows(t testing.TB, pool *pgxpool.Pool, key string) int64 {
	t.Helper()
	var n int64
	err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM idempotency_keys WHERE key = $1`, key).Scan(&n)
	if err != nil {
		t.Fatalf("count idempotency rows for %q: %v", key, err)
	}
	return n
}

// svcPaymentCount counts all payment rows. It shows whether a retry created a
// second payment.
func svcPaymentCount(t testing.TB, pool *pgxpool.Pool) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM payments`).Scan(&n); err != nil {
		t.Fatalf("count payments: %v", err)
	}
	return n
}

// svcSnap is the state of one payment at one moment: the row and the ledger
// balances. A snapshot taken before a rejected operation must equal the one
// taken after it.
type svcSnap struct {
	// p is the payment row, or nil when the payment does not exist.
	p *Payment
	// bal is the ledger sum per account. It is nil when p is nil.
	bal map[Account]int64
}

// svcSnapshot reads the payment row and its ledger balances for id. A missing
// payment is not an error here, because some tests check unknown ids.
func svcSnapshot(t testing.TB, pool *pgxpool.Pool, id PaymentID) svcSnap {
	t.Helper()
	ctx := context.Background()
	p, err := GetPayment(ctx, pool, id)
	if errors.Is(err, ErrPaymentNotFound) {
		return svcSnap{}
	}
	if err != nil {
		t.Fatalf("get payment %s: %v", id, err)
	}
	bal, err := Balances(ctx, pool, id)
	if err != nil {
		t.Fatalf("balances %s: %v", id, err)
	}
	return svcSnap{p: p, bal: bal}
}

// svcSameSnap reports whether two snapshots describe the same state. It
// compares every field a rejected operation must leave alone, including
// updated_at, which only changes on a successful write.
func svcSameSnap(a, b svcSnap) bool {
	if (a.p == nil) != (b.p == nil) {
		return false
	}
	if a.p == nil {
		return true
	}
	if a.p.Status != b.p.Status || a.p.Authorized != b.p.Authorized ||
		a.p.Captured != b.p.Captured || a.p.Refunded != b.p.Refunded ||
		a.p.Released != b.p.Released || !a.p.UpdatedAt.Equal(b.p.UpdatedAt) {
		return false
	}
	for _, acct := range []Account{AccountPatient, AccountHold, AccountPharmacy} {
		if a.bal[acct] != b.bal[acct] {
			return false
		}
	}
	return true
}

// svcCheckS3b checks rule S3b and S4 for one payment against the database.
// The stored amounts must equal the ledger sums in the form the spec gives:
// hold = authorized - captured - released, pharmacy = captured - refunded,
// and patient = refunded + released - authorized. It also checks S4, that
// captured <= authorized and refunded <= captured. Released is always zero
// in these tests because no operation releases a hold yet, but the formula
// includes it so the check stays right when it does.
func svcCheckS3b(t testing.TB, pool *pgxpool.Pool, id PaymentID) {
	t.Helper()
	ctx := context.Background()
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("S3b: get payment %s: %v", id, err)
	}
	bal, err := Balances(ctx, pool, id)
	if err != nil {
		t.Fatalf("S3b: balances %s: %v", id, err)
	}

	// S3b: each ledger account equals its formula over the stored amounts.
	if got, want := bal[AccountHold], p.Authorized-p.Captured-p.Released; got != want {
		t.Errorf("S3b: hold balance = %d, want authorized-captured-released = %d", got, want)
	}
	if got, want := bal[AccountPharmacy], p.Captured-p.Refunded; got != want {
		t.Errorf("S3b: pharmacy balance = %d, want captured-refunded = %d", got, want)
	}
	if got, want := bal[AccountPatient], p.Refunded+p.Released-p.Authorized; got != want {
		t.Errorf("S3b: patient balance = %d, want refunded+released-authorized = %d", got, want)
	}

	// S4: the order of money flow. The table CHECK enforces the same thing,
	// so a failure here means the Go code let an impossible state through.
	if !(p.Captured <= p.Authorized && p.Refunded <= p.Captured) {
		t.Errorf("S4: captured=%d authorized=%d refunded=%d breaks captured<=authorized and refunded<=captured",
			p.Captured, p.Authorized, p.Refunded)
	}
}

// svcMustAuthorize runs Authorize and fails the test on any error or on an
// unexpected rejection. It returns the Result for the test to use.
func svcMustAuthorize(t testing.TB, svc *Service, key string, amount int64) Result {
	t.Helper()
	r, err := svc.Authorize(context.Background(), key, amount, time.Hour)
	if err != nil {
		t.Fatalf("Authorize(%q, %d): %v", key, amount, err)
	}
	if r.Rejected {
		t.Fatalf("Authorize(%q, %d) rejected: %s", key, amount, r.Reason)
	}
	return r
}

// svcMustCapture runs Capture and fails the test on any error or rejection.
func svcMustCapture(t testing.TB, svc *Service, key string, id PaymentID, amount int64) Result {
	t.Helper()
	r, err := svc.Capture(context.Background(), key, id, amount)
	if err != nil {
		t.Fatalf("Capture(%q, %d): %v", key, amount, err)
	}
	if r.Rejected {
		t.Fatalf("Capture(%q, %d) rejected: %s", key, amount, r.Reason)
	}
	return r
}

// svcMustRefund runs Refund and fails the test on any error or rejection.
func svcMustRefund(t testing.TB, svc *Service, key string, id PaymentID, amount int64) Result {
	t.Helper()
	r, err := svc.Refund(context.Background(), key, id, amount)
	if err != nil {
		t.Fatalf("Refund(%q, %d): %v", key, amount, err)
	}
	if r.Rejected {
		t.Fatalf("Refund(%q, %d) rejected: %s", key, amount, r.Reason)
	}
	return r
}

// TestServiceHappyPath runs authorize 1000, capture 600, capture 400 and
// refund 300 on one payment. After each step it checks the Result amounts,
// the status, the ledger balances (S3b) and the S4 order.
func TestServiceHappyPath(t *testing.T) {
	pool := svcPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	// Each step is one operation and the values it must produce. The
	// balances are written out by hand, so the table is the spec and the
	// formulas in svcCheckS3b are a second check on top.
	steps := []struct {
		name       string
		run        func(id PaymentID) (Result, error)
		wantStatus Status
		wantAuth   int64
		wantCap    int64
		wantRef    int64
		wantHold   int64
		wantPharm  int64
		wantPatien int64
	}{
		{
			name: "authorize 1000",
			run: func(PaymentID) (Result, error) {
				return svc.Authorize(ctx, "happy-auth", 1000, time.Hour)
			},
			wantStatus: StatusAuthorized, wantAuth: 1000,
			wantHold: 1000, wantPharm: 0, wantPatien: -1000,
		},
		{
			name: "capture 600",
			run: func(id PaymentID) (Result, error) {
				return svc.Capture(ctx, "happy-cap-1", id, 600)
			},
			wantStatus: StatusCaptured, wantAuth: 1000, wantCap: 600,
			wantHold: 400, wantPharm: 600, wantPatien: -1000,
		},
		{
			name: "capture 400",
			run: func(id PaymentID) (Result, error) {
				return svc.Capture(ctx, "happy-cap-2", id, 400)
			},
			wantStatus: StatusCaptured, wantAuth: 1000, wantCap: 1000,
			wantHold: 0, wantPharm: 1000, wantPatien: -1000,
		},
		{
			name: "refund 300",
			run: func(id PaymentID) (Result, error) {
				return svc.Refund(ctx, "happy-ref-1", id, 300)
			},
			wantStatus: StatusRefunded, wantAuth: 1000, wantCap: 1000, wantRef: 300,
			wantHold: 0, wantPharm: 700, wantPatien: -700,
		},
	}

	var id PaymentID
	for i, st := range steps {
		r, err := st.run(id)
		if err != nil {
			t.Fatalf("step %q: %v", st.name, err)
		}
		if r.Rejected {
			t.Fatalf("step %q rejected: %s", st.name, r.Reason)
		}
		// The first step creates the payment, so its id is only known now.
		if i == 0 {
			id = r.PaymentID
		}
		if r.PaymentID != id {
			t.Errorf("step %q: PaymentID = %s, want %s", st.name, r.PaymentID, id)
		}

		// Result amounts and status.
		if r.Status != st.wantStatus || r.Authorized != st.wantAuth ||
			r.Captured != st.wantCap || r.Refunded != st.wantRef {
			t.Errorf("step %q: result = {status %s auth %d cap %d ref %d}, want {status %s auth %d cap %d ref %d}",
				st.name, r.Status, r.Authorized, r.Captured, r.Refunded,
				st.wantStatus, st.wantAuth, st.wantCap, st.wantRef)
		}

		// S4 on the Result itself.
		if !(r.Captured <= r.Authorized && r.Refunded <= r.Captured) {
			t.Errorf("step %q: S4 violated on result: %+v", st.name, r)
		}

		// S3b: the ledger balances match the expected numbers from the table.
		bal, err := Balances(ctx, pool, id)
		if err != nil {
			t.Fatalf("step %q: balances: %v", st.name, err)
		}
		if bal[AccountHold] != st.wantHold || bal[AccountPharmacy] != st.wantPharm || bal[AccountPatient] != st.wantPatien {
			t.Errorf("step %q: balances hold=%d pharmacy=%d patient=%d, want hold=%d pharmacy=%d patient=%d",
				st.name, bal[AccountHold], bal[AccountPharmacy], bal[AccountPatient],
				st.wantHold, st.wantPharm, st.wantPatien)
		}

		// S3b via the formulas, against the stored row.
		svcCheckS3b(t, pool, id)
	}
}

// TestServiceReplaySameKey checks rule S1 for each operation. A retry with
// the same key and the same request must return the same Result and must not
// run the work again. The same key with a different request must fail with
// ErrRequestMismatch.
func TestServiceReplaySameKey(t *testing.T) {
	pool := svcPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	// Authorize twice with one key. Both calls must return the same Result,
	// including the same PaymentID, and only one payment row may exist.
	a1, err := svc.Authorize(ctx, "replay-auth", 1000, time.Hour)
	if err != nil {
		t.Fatalf("first Authorize: %v", err)
	}
	a2, err := svc.Authorize(ctx, "replay-auth", 1000, time.Hour)
	if err != nil {
		t.Fatalf("second Authorize: %v", err)
	}
	if a1 != a2 {
		t.Errorf("Authorize replay: got %+v then %+v, want the same Result", a1, a2)
	}
	if n := svcPaymentCount(t, pool); n != 1 {
		t.Errorf("payments after Authorize retry = %d, want 1", n)
	}
	if n := svcTxnRows(t, pool, "replay-auth"); n != 2 {
		t.Errorf("ledger rows for replayed Authorize = %d, want 2", n)
	}

	// Capture twice with one key. The second call replays. The amount is
	// captured once.
	c1, err := svc.Capture(ctx, "replay-cap", a1.PaymentID, 600)
	if err != nil {
		t.Fatalf("first Capture: %v", err)
	}
	c2, err := svc.Capture(ctx, "replay-cap", a1.PaymentID, 600)
	if err != nil {
		t.Fatalf("second Capture: %v", err)
	}
	if c1 != c2 {
		t.Errorf("Capture replay: got %+v then %+v, want the same Result", c1, c2)
	}
	if c2.Captured != 600 {
		t.Errorf("Capture replay: captured = %d, want 600 (captured once)", c2.Captured)
	}
	if n := svcTxnRows(t, pool, "replay-cap"); n != 2 {
		t.Errorf("ledger rows for replayed Capture = %d, want 2", n)
	}
	svcCheckS3b(t, pool, a1.PaymentID)

	// Refund twice with one key. Same rule: one effect, one answer.
	r1, err := svc.Refund(ctx, "replay-ref", a1.PaymentID, 100)
	if err != nil {
		t.Fatalf("first Refund: %v", err)
	}
	r2, err := svc.Refund(ctx, "replay-ref", a1.PaymentID, 100)
	if err != nil {
		t.Fatalf("second Refund: %v", err)
	}
	if r1 != r2 || r2.Refunded != 100 {
		t.Errorf("Refund replay: got %+v then %+v, want the same Result with refunded 100", r1, r2)
	}
	svcCheckS3b(t, pool, a1.PaymentID)

	// Same key, different request. Each case reuses the key from above with
	// a changed amount, so the stored hash differs. The error must be the
	// sentinel from the idempotency package.
	mismatch := []struct {
		name string
		run  func() (Result, error)
	}{
		{"authorize amount changed", func() (Result, error) {
			return svc.Authorize(ctx, "replay-auth", 999, time.Hour)
		}},
		{"capture amount changed", func() (Result, error) {
			return svc.Capture(ctx, "replay-cap", a1.PaymentID, 700)
		}},
		{"capture key used as refund", func() (Result, error) {
			return svc.Refund(ctx, "replay-cap", a1.PaymentID, 600)
		}},
	}
	for _, tc := range mismatch {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.run()
			if !errors.Is(err, idempotency.ErrRequestMismatch) {
				t.Fatalf("err = %v, want idempotency.ErrRequestMismatch", err)
			}
		})
	}
}

// TestServiceRejections checks that each business refusal returns a Result
// with Rejected set and the right Reason, with a nil error. It also checks
// that a refusal writes no ledger rows and changes no amount, status or
// balance.
func TestServiceRejections(t *testing.T) {
	ctx := context.Background()

	// Each case builds its own state with setup and then runs one operation
	// that must be refused. The pool is cleared per case, so cases do not
	// share payments.
	cases := []struct {
		name string
		// setup builds the state the case needs and returns the payment id.
		// A zero id means the case uses an unknown id, set in run.
		setup func(t *testing.T, svc *Service) PaymentID
		// run does the one operation that must be refused.
		run func(svc *Service, id PaymentID) (Result, error)
		// reason is the Reason the refusal must carry.
		reason string
	}{
		{
			name: "capture over authorized",
			setup: func(t *testing.T, svc *Service) PaymentID {
				return svcMustAuthorize(t, svc, "rej-auth", 1000).PaymentID
			},
			run: func(svc *Service, id PaymentID) (Result, error) {
				return svc.Capture(ctx, "rej-op", id, 1001)
			},
			reason: "insufficient_authorization",
		},
		{
			name: "capture beyond remaining hold",
			setup: func(t *testing.T, svc *Service) PaymentID {
				id := svcMustAuthorize(t, svc, "rej-auth", 1000).PaymentID
				svcMustCapture(t, svc, "rej-setup-cap", id, 600)
				return id
			},
			run: func(svc *Service, id PaymentID) (Result, error) {
				return svc.Capture(ctx, "rej-op", id, 401)
			},
			reason: "insufficient_authorization",
		},
		{
			name: "refund over captured",
			setup: func(t *testing.T, svc *Service) PaymentID {
				id := svcMustAuthorize(t, svc, "rej-auth", 1000).PaymentID
				svcMustCapture(t, svc, "rej-setup-cap", id, 600)
				return id
			},
			run: func(svc *Service, id PaymentID) (Result, error) {
				return svc.Refund(ctx, "rej-op", id, 601)
			},
			reason: "insufficient_capture",
		},
		{
			name: "refund on authorized only",
			setup: func(t *testing.T, svc *Service) PaymentID {
				return svcMustAuthorize(t, svc, "rej-auth", 1000).PaymentID
			},
			run: func(svc *Service, id PaymentID) (Result, error) {
				return svc.Refund(ctx, "rej-op", id, 100)
			},
			reason: "wrong_status",
		},
		{
			name: "capture after full refund",
			setup: func(t *testing.T, svc *Service) PaymentID {
				id := svcMustAuthorize(t, svc, "rej-auth", 1000).PaymentID
				svcMustCapture(t, svc, "rej-setup-cap", id, 1000)
				svcMustRefund(t, svc, "rej-setup-ref", id, 1000)
				return id
			},
			run: func(svc *Service, id PaymentID) (Result, error) {
				// Status is refunded, so the status check fires first, even
				// though 1 would also be more than the hold left.
				return svc.Capture(ctx, "rej-op", id, 1)
			},
			reason: "wrong_status",
		},
		{
			name: "capture unknown id",
			setup: func(t *testing.T, svc *Service) PaymentID {
				return PaymentID{}
			},
			run: func(svc *Service, _ PaymentID) (Result, error) {
				unknown, err := NewPaymentID()
				if err != nil {
					return Result{}, err
				}
				return svc.Capture(ctx, "rej-op", unknown, 100)
			},
			reason: "not_found",
		},
		{
			name: "refund unknown id",
			setup: func(t *testing.T, svc *Service) PaymentID {
				return PaymentID{}
			},
			run: func(svc *Service, _ PaymentID) (Result, error) {
				unknown, err := NewPaymentID()
				if err != nil {
					return Result{}, err
				}
				return svc.Refund(ctx, "rej-op", unknown, 100)
			},
			reason: "not_found",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := svcPool(t)
			svc := NewService(pool, time.Hour)

			id := tc.setup(t, svc)
			// Snapshot before the refused operation. Unknown ids have no
			// payment, so the snapshot is empty for them.
			before := svcSnapshot(t, pool, id)

			res, err := tc.run(svc, id)
			if err != nil {
				t.Fatalf("run: unexpected Go error %v; a refusal must be a Result", err)
			}
			if !res.Rejected {
				t.Fatalf("result = %+v, want Rejected", res)
			}
			if res.Reason != tc.reason {
				t.Errorf("Reason = %q, want %q", res.Reason, tc.reason)
			}

			// The refusal must change nothing: no ledger rows, and the payment
			// row and balances are exactly as before.
			if n := svcTxnRows(t, pool, "rej-op"); n != 0 {
				t.Errorf("ledger rows written by refused op = %d, want 0", n)
			}
			after := svcSnapshot(t, pool, id)
			if !svcSameSnap(before, after) {
				t.Errorf("state changed by refused op: before %+v after %+v", before, after)
			}

			// For a known payment, the Result carries the current amounts from
			// the locked row, which here are the same as the stored row.
			if before.p != nil {
				if res.PaymentID != id || res.Status != before.p.Status ||
					res.Authorized != before.p.Authorized ||
					res.Captured != before.p.Captured || res.Refunded != before.p.Refunded {
					t.Errorf("rejected Result %+v does not match row %+v", res, before.p)
				}
				svcCheckS3b(t, pool, id)
			}
		})
	}
}

// TestServiceRejectedRetryReplays checks design fact 2 and rule S1 together. A
// rejected request is stored under its key, so a retry of it gets the same
// refusal and does not run the check again. The test changes the state so a
// fresh request with the same amount would now succeed, and checks that the
// retry still gets the old refusal.
func TestServiceRejectedRetryReplays(t *testing.T) {
	pool := svcPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	id := svcMustAuthorize(t, svc, "retry-auth", 1000).PaymentID

	// Refund on an authorized-only payment is refused with wrong_status.
	first, err := svc.Refund(ctx, "retry-ref", id, 500)
	if err != nil {
		t.Fatalf("first Refund: %v", err)
	}
	if !first.Rejected || first.Reason != "wrong_status" {
		t.Fatalf("first Refund = %+v, want Rejected wrong_status", first)
	}

	// Change the state so the same refund would now be allowed.
	svcMustCapture(t, svc, "retry-cap", id, 500)

	// The retry must return the stored refusal, byte for byte the same Result.
	retry, err := svc.Refund(ctx, "retry-ref", id, 500)
	if err != nil {
		t.Fatalf("retry Refund: %v", err)
	}
	if retry != first {
		t.Errorf("retry = %+v, want the stored rejection %+v", retry, first)
	}

	// Nothing was written for the refused key, so the refund did not happen.
	if n := svcTxnRows(t, pool, "retry-ref"); n != 0 {
		t.Errorf("ledger rows for refused key = %d, want 0", n)
	}
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("get payment: %v", err)
	}
	if p.Refunded != 0 {
		t.Errorf("refunded = %d after replayed refusal, want 0", p.Refunded)
	}

	// Proof that the state would have allowed the refund: a fresh key with
	// the same amount now succeeds.
	fresh, err := svc.Refund(ctx, "retry-ref-2", id, 500)
	if err != nil {
		t.Fatalf("fresh Refund: %v", err)
	}
	if fresh.Rejected || fresh.Refunded != 500 {
		t.Errorf("fresh Refund = %+v, want accepted with refunded 500", fresh)
	}
	svcCheckS3b(t, pool, id)
}

// TestServiceInvalidAmount checks that a non-positive amount is a Go error
// (ErrInvalidAmount), not a rejection. The check happens before the
// transaction starts, so the key is not claimed and nothing is written.
func TestServiceInvalidAmount(t *testing.T) {
	pool := svcPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	id := svcMustAuthorize(t, svc, "inv-auth", 1000).PaymentID

	cases := []struct {
		name   string
		key    string
		amount int64
		run    func(key string, amount int64) (Result, error)
	}{
		{"authorize zero", "inv-a0", 0, func(k string, a int64) (Result, error) {
			return svc.Authorize(ctx, k, a, time.Hour)
		}},
		{"authorize negative", "inv-a-neg", -5, func(k string, a int64) (Result, error) {
			return svc.Authorize(ctx, k, a, time.Hour)
		}},
		{"capture zero", "inv-c0", 0, func(k string, a int64) (Result, error) {
			return svc.Capture(ctx, k, id, a)
		}},
		{"capture negative", "inv-c-neg", -1, func(k string, a int64) (Result, error) {
			return svc.Capture(ctx, k, id, a)
		}},
		{"refund zero", "inv-r0", 0, func(k string, a int64) (Result, error) {
			return svc.Refund(ctx, k, id, a)
		}},
		{"refund negative", "inv-r-neg", -1, func(k string, a int64) (Result, error) {
			return svc.Refund(ctx, k, id, a)
		}},
	}

	before := svcSnapshot(t, pool, id)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.run(tc.key, tc.amount)
			if !errors.Is(err, ErrInvalidAmount) {
				t.Fatalf("err = %v, want ErrInvalidAmount", err)
			}
			// Bad input stops before the key is claimed, so a later valid
			// request with the same key is not blocked.
			if n := svcKeyRows(t, pool, tc.key); n != 0 {
				t.Errorf("idempotency rows for invalid request = %d, want 0", n)
			}
		})
	}

	// None of the invalid requests changed the payment or wrote a row.
	after := svcSnapshot(t, pool, id)
	if !svcSameSnap(before, after) {
		t.Errorf("payment changed by invalid requests: before %+v after %+v", before, after)
	}
}

// TestServiceHoldExpired checks rule S9b at the service level. A hold whose
// expires_at has passed must refuse a capture with hold_expired, and the refusal
// must leave the payment and the ledger unchanged.
func TestServiceHoldExpired(t *testing.T) {
	pool := svcPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	// A 1 millisecond hold. Its expires_at is now() + 1ms on the Postgres
	// clock, so the sleep below is long enough for it to pass.
	auth, err := svc.Authorize(ctx, "expire-auth", 1000, time.Millisecond)
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	authRows := svcTxnRows(t, pool, "expire-auth")
	before := svcSnapshot(t, pool, auth.PaymentID)

	time.Sleep(50 * time.Millisecond)

	res, err := svc.Capture(ctx, "expire-cap", auth.PaymentID, 600)
	if err != nil {
		t.Fatalf("Capture after expiry: %v; a refusal must be a Result", err)
	}
	if !res.Rejected || res.Reason != "hold_expired" {
		t.Fatalf("Capture = %+v, want Rejected hold_expired", res)
	}
	if res.Captured != 0 || res.Authorized != 1000 || res.Status != StatusAuthorized {
		t.Errorf("rejected Result amounts = %+v, want authorized 1000, captured 0, status authorized", res)
	}

	// The refusal must not change the payment or add ledger rows under
	// the capture key. Rows from the authorize are still there and unchanged.
	after := svcSnapshot(t, pool, auth.PaymentID)
	if !svcSameSnap(before, after) {
		t.Errorf("state changed by expired capture: before %+v after %+v", before, after)
	}
	if n := svcTxnRows(t, pool, "expire-cap"); n != 0 {
		t.Errorf("ledger rows for refused capture = %d, want 0", n)
	}
	if n := svcTxnRows(t, pool, "expire-auth"); n != authRows {
		t.Errorf("authorize ledger rows changed: %d, want %d", n, authRows)
	}

	// A retry with the same key returns the same refusal (S1 and design
	// fact 2).
	again, err := svc.Capture(ctx, "expire-cap", auth.PaymentID, 600)
	if err != nil {
		t.Fatalf("retry Capture: %v", err)
	}
	if again != res {
		t.Errorf("retry = %+v, want %+v", again, res)
	}
	svcCheckS3b(t, pool, auth.PaymentID)
}

// TestServiceConcurrentCaptureDifferentKeys runs ten captures of 300 at the
// same time on one hold of 1000, each with its own key. Only three can fit
// (300, 600 and 900). The row lock serializes them, so the outcome is
// deterministic in count: exactly three succeed and seven are refused.
func TestServiceConcurrentCaptureDifferentKeys(t *testing.T) {
	pool := svcPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	id := svcMustAuthorize(t, svc, "conc-auth", 1000).PaymentID

	const n = 10
	results := make([]Result, n)
	errs := make([]error, n)

	// start holds every goroutine until all are ready, so they contend for the
	// lock together instead of running one after another.
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = svc.Capture(ctx, fmt.Sprintf("conc-cap-%d", i), id, 300)
		}(i)
	}
	close(start)
	wg.Wait()

	var okCaptured []int64
	rejected := 0
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Errorf("capture %d: Go error %v", i, errs[i])
			continue
		}
		if results[i].Rejected {
			if results[i].Reason != "insufficient_authorization" {
				t.Errorf("capture %d: reason %q, want insufficient_authorization", i, results[i].Reason)
			}
			rejected++
			continue
		}
		okCaptured = append(okCaptured, results[i].Captured)
	}

	if len(okCaptured) != 3 || rejected != 7 {
		t.Fatalf("succeeded = %d, rejected = %d; want 3 and 7", len(okCaptured), rejected)
	}

	// The three successes saw the running total 300, 600 and 900, in some
	// order. Each must be one of those values, and the three must be distinct.
	seen := map[int64]bool{}
	for _, c := range okCaptured {
		if c != 300 && c != 600 && c != 900 {
			t.Errorf("success reported captured = %d, want 300, 600 or 900", c)
		}
		if seen[c] {
			t.Errorf("two successes reported captured = %d", c)
		}
		seen[c] = true
	}

	// Final state: 900 captured, and the ledger still balances (S3b, S4).
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("get payment: %v", err)
	}
	if p.Captured != 900 {
		t.Errorf("final captured = %d, want 900", p.Captured)
	}
	svcCheckS3b(t, pool, id)
}

// TestServiceConcurrentCaptureSameKey runs ten captures of 300 at the same time,
// all with one key. The idempotency claim lets one transaction do the work,
// and the others wait and then replay its Result (S1). All ten must return
// the same Result and the amount must be captured once.
func TestServiceConcurrentCaptureSameKey(t *testing.T) {
	pool := svcPool(t)
	svc := NewService(pool, time.Hour)
	ctx := context.Background()

	id := svcMustAuthorize(t, svc, "same-auth", 1000).PaymentID

	const n = 10
	results := make([]Result, n)
	errs := make([]error, n)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = svc.Capture(ctx, "same-cap", id, 300)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Errorf("capture %d: Go error %v", i, errs[i])
			continue
		}
		if results[i] != results[0] {
			t.Errorf("capture %d: result %+v, want the same as capture 0 %+v", i, results[i], results[0])
		}
	}
	if results[0].Rejected || results[0].Captured != 300 {
		t.Errorf("shared result = %+v, want accepted with captured 300", results[0])
	}

	// The amount is captured exactly once: the row shows 300 and only one
	// capture's worth of ledger rows exists under the key.
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("get payment: %v", err)
	}
	if p.Captured != 300 {
		t.Errorf("captured = %d, want 300", p.Captured)
	}
	if n := svcTxnRows(t, pool, "same-cap"); n != 2 {
		t.Errorf("ledger rows under shared key = %d, want 2", n)
	}
	svcCheckS3b(t, pool, id)
}
