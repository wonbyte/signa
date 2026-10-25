package payments

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wonbyte/signa/internal/idempotency"
)

// These tests cover the durable half of S1: an effect that landed under a
// key is never applied again, also after the key's idempotency row was
// deleted by the TTL sweep (idempotency.DeleteExpired). The ledger, whose
// txn_id is the client key, is the permanent record that runOperation checks
// on a fresh claim. The checkout saga depends on this when it re-sends
// "<checkout id>:authorize" or ":capture" days later (design fact 5).

// sweepKey deletes the idempotency row of key directly in SQL. It simulates
// the TTL sweep, which deletes a finished key after keyTTL.
func sweepKey(t testing.TB, pool *pgxpool.Pool, key string) {
	t.Helper()
	tag, err := pool.Exec(context.Background(), `DELETE FROM idempotency_keys WHERE key = $1`, key)
	if err != nil {
		t.Fatalf("delete key %q: %v", key, err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("delete key %q: deleted %d rows, want 1", key, tag.RowsAffected())
	}
}

// outboxCount returns the number of outbox rows. Every published change adds
// exactly one, so the count shows whether a call published an event.
func outboxCount(t testing.TB, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox`).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	return n
}

// TestDurableDedupeAuthorize runs Authorize with key K, deletes K's
// idempotency row, and sends Authorize K again. The second call must find
// the first payment through the ledger: same payment id, no second payment,
// no second ledger txn, no second event. The re-sent key is stored again, so
// a third call is a plain replay of the second reply.
func TestDurableDedupeAuthorize(t *testing.T) {
	pool := srvPool(t)
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	first := svcMustAuthorize(t, svc, "co-1:authorize", 1000)
	events := outboxCount(t, pool)
	sweepKey(t, pool, "co-1:authorize")

	second, err := svc.Authorize(ctx, "co-1:authorize", 1000, time.Hour)
	if err != nil {
		t.Fatalf("re-sent Authorize: %v", err)
	}
	if second.Rejected || second.PaymentID != first.PaymentID {
		t.Fatalf("re-sent Authorize = %+v, want success for payment %s", second, first.PaymentID)
	}
	// Nothing changed since the first call, so the reply is the same.
	if second != first {
		t.Errorf("re-sent Authorize = %+v, want %+v", second, first)
	}
	if n := svcPaymentCount(t, pool); n != 1 {
		t.Errorf("payments = %d, want 1", n)
	}
	if n := svcTxnRows(t, pool, "co-1:authorize"); n != 2 {
		t.Errorf("ledger rows under the key = %d, want 2 (one txn)", n)
	}
	if n := outboxCount(t, pool); n != events {
		t.Errorf("outbox rows = %d, want %d (no second event)", n, events)
	}
	if n := svcKeyRows(t, pool, "co-1:authorize"); n != 1 {
		t.Errorf("idempotency rows for the key = %d, want 1 (stored again)", n)
	}

	third, err := svc.Authorize(ctx, "co-1:authorize", 1000, time.Hour)
	if err != nil || third != second {
		t.Errorf("third Authorize = %+v, %v; want replay %+v", third, err, second)
	}
	svcCheckS3b(t, pool, first.PaymentID)
}

// TestDurableDedupeAfterLaterWrites checks that the reply to a re-sent key
// after the TTL sweep is built from the CURRENT payment row, as a success,
// and that each operation's effect is still applied once. Each case runs one
// operation under key K, then more operations, then sweeps K and re-sends
// it.
func TestDurableDedupeAfterLaterWrites(t *testing.T) {
	type call func(t *testing.T, svc *Service, id PaymentID) (Result, error)
	tests := []struct {
		name   string
		key    string
		op     call // the operation under test, run twice under key
		before call // runs before the first op (nil: nothing)
		after  call // runs between the first op and the re-send (nil: nothing)
		want   func(p *Payment) bool
	}{
		{
			name: "capture",
			key:  "co-1:capture",
			op: func(t *testing.T, svc *Service, id PaymentID) (Result, error) {
				return svc.Capture(context.Background(), "co-1:capture", id, 400)
			},
			after: func(t *testing.T, svc *Service, id PaymentID) (Result, error) {
				return svc.Refund(context.Background(), "co-1:refund", id, 100)
			},
			// Captured once (400, not 800), state as of the refund.
			want: func(p *Payment) bool {
				return p.Captured == 400 && p.Refunded == 100 && p.Status == StatusRefunded
			},
		},
		{
			name: "refund",
			key:  "co-1:refund",
			before: func(t *testing.T, svc *Service, id PaymentID) (Result, error) {
				return svc.Capture(context.Background(), "co-1:capture", id, 400)
			},
			op: func(t *testing.T, svc *Service, id PaymentID) (Result, error) {
				return svc.Refund(context.Background(), "co-1:refund", id, 100)
			},
			want: func(p *Payment) bool { return p.Refunded == 100 },
		},
		{
			name: "void",
			key:  "co-1:void",
			before: func(t *testing.T, svc *Service, id PaymentID) (Result, error) {
				return svc.Capture(context.Background(), "co-1:capture", id, 400)
			},
			op: func(t *testing.T, svc *Service, id PaymentID) (Result, error) {
				return svc.Void(context.Background(), "co-1:void", id)
			},
			want: func(p *Payment) bool { return p.Released == 600 && p.Captured == 400 },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool := srvPool(t)
			svc := NewService(pool, time.Hour)
			id := svcMustAuthorize(t, svc, "co-1:authorize", 1000).PaymentID

			run := func(name string, c call) Result {
				t.Helper()
				r, err := c(t, svc, id)
				if err != nil || r.Rejected {
					t.Fatalf("%s = %+v, %v; want success", name, r, err)
				}
				return r
			}
			if tc.before != nil {
				run("before", tc.before)
			}
			run("first op", tc.op)
			if tc.after != nil {
				run("after", tc.after)
			}
			rows := svcTxnRows(t, pool, tc.key)
			events := outboxCount(t, pool)
			sweepKey(t, pool, tc.key)

			again := run("re-sent op", tc.op)
			p, err := GetPayment(context.Background(), pool, id)
			if err != nil {
				t.Fatalf("GetPayment: %v", err)
			}
			if !tc.want(p) {
				t.Errorf("payment after re-send = %+v, effect applied twice or lost", p)
			}
			// The reply is the current state of the payment.
			if want := resultFromPayment(p); again != want {
				t.Errorf("re-sent reply = %+v, want current state %+v", again, want)
			}
			if n := svcTxnRows(t, pool, tc.key); n != rows {
				t.Errorf("ledger rows under the key = %d, want %d", n, rows)
			}
			if n := outboxCount(t, pool); n != events {
				t.Errorf("outbox rows = %d, want %d (no new event)", n, events)
			}
			svcCheckS3b(t, pool, id)
		})
	}
}

// TestDurableDedupeMismatch checks that a key re-sent after the TTL sweep
// for a DIFFERENT request is refused with idempotency.ErrRequestMismatch,
// the same answer Claim gives while the key row exists. The ledger txn under
// the key names the payment and the shape of the original operation, which
// is what is compared. Nothing is written and nothing is claimed.
func TestDurableDedupeMismatch(t *testing.T) {
	pool := srvPool(t)
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	a := svcMustAuthorize(t, svc, "auth-a", 1000).PaymentID
	b := svcMustAuthorize(t, svc, "auth-b", 1000).PaymentID
	svcMustCapture(t, svc, "K", a, 400)
	sweepKey(t, pool, "K")
	sweepKey(t, pool, "auth-a")

	tests := []struct {
		name string
		run  func() (Result, error)
	}{
		{"capture of another payment", func() (Result, error) { return svc.Capture(ctx, "K", b, 400) }},
		{"capture of another amount", func() (Result, error) { return svc.Capture(ctx, "K", a, 500) }},
		{"capture key used as refund", func() (Result, error) { return svc.Refund(ctx, "K", a, 400) }},
		{"capture key used as void", func() (Result, error) { return svc.Void(ctx, "K", a) }},
		{"capture key used as authorize", func() (Result, error) { return svc.Authorize(ctx, "K", 400, time.Hour) }},
		{"authorize of another amount", func() (Result, error) { return svc.Authorize(ctx, "auth-a", 999, time.Hour) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			events := outboxCount(t, pool)
			_, err := tc.run()
			if !errors.Is(err, idempotency.ErrRequestMismatch) {
				t.Fatalf("err = %v, want idempotency.ErrRequestMismatch", err)
			}
			if n := svcKeyRows(t, pool, "K"); n != 0 {
				t.Errorf("idempotency rows for K = %d, want 0 (rolled back)", n)
			}
			if n := svcTxnRows(t, pool, "K"); n != 2 {
				t.Errorf("ledger rows under K = %d, want 2", n)
			}
			if n := outboxCount(t, pool); n != events {
				t.Errorf("outbox rows = %d, want %d", n, events)
			}
		})
	}
	if n := svcPaymentCount(t, pool); n != 2 {
		t.Errorf("payments = %d, want 2", n)
	}
}

// TestDurableDedupeRefusalIsDecidedAgain checks the other side of the rule:
// a refused request writes no ledger rows, so after its key is swept a
// re-send is decided again on the current state. Here a capture is refused
// for too large an amount; after the sweep the re-send is checked again and,
// since the amount still does not fit, refused again. A Void that released
// nothing also has no ledger rows; after the sweep its re-send is a success
// again, with no event.
func TestDurableDedupeRefusalIsDecidedAgain(t *testing.T) {
	pool := srvPool(t)
	ctx := context.Background()
	svc := NewService(pool, time.Hour)
	id := svcMustAuthorize(t, svc, "auth", 1000).PaymentID

	r, err := svc.Capture(ctx, "K", id, 5000)
	if err != nil || !r.Rejected {
		t.Fatalf("capture 5000 = %+v, %v; want rejected", r, err)
	}
	sweepKey(t, pool, "K")
	r2, err := svc.Capture(ctx, "K", id, 5000)
	if err != nil || !r2.Rejected || r2.Reason != reasonInsufficientAuthorization {
		t.Fatalf("re-sent refused capture = %+v, %v; want rejected again", r2, err)
	}

	svcMustCapture(t, svc, "cap-all", id, 1000)
	events := outboxCount(t, pool)
	v, err := svc.Void(ctx, "V", id)
	if err != nil || v.Rejected {
		t.Fatalf("no-op void = %+v, %v", v, err)
	}
	sweepKey(t, pool, "V")
	v2, err := svc.Void(ctx, "V", id)
	if err != nil || v2 != v {
		t.Fatalf("re-sent no-op void = %+v, %v; want %+v", v2, err, v)
	}
	if n := outboxCount(t, pool); n != events {
		t.Errorf("outbox rows = %d, want %d", n, events)
	}
}

// TestReservedKeyRefused checks that a client key with a system txn prefix
// is refused with ErrReservedKey for every operation, before anything is
// claimed or written.
func TestReservedKeyRefused(t *testing.T) {
	pool := svcPool(t)
	ctx := context.Background()
	svc := NewService(pool, time.Hour)
	id := svcMustAuthorize(t, svc, "auth", 1000).PaymentID
	key := expireTxnPrefix + id.String()

	tests := []struct {
		name string
		run  func() (Result, error)
	}{
		{"authorize", func() (Result, error) { return svc.Authorize(ctx, key, 1, time.Hour) }},
		{"capture", func() (Result, error) { return svc.Capture(ctx, key, id, 1) }},
		{"refund", func() (Result, error) { return svc.Refund(ctx, key, id, 1) }},
		{"void", func() (Result, error) { return svc.Void(ctx, key, id) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.run(); !errors.Is(err, ErrReservedKey) {
				t.Fatalf("err = %v, want ErrReservedKey", err)
			}
			if n := svcKeyRows(t, pool, key); n != 0 {
				t.Errorf("idempotency rows = %d, want 0", n)
			}
		})
	}
}

// TestLedgerMatchesOp checks the shape comparison of the ledger fence
// without a database. Each operation matches only the rows it writes, for
// its own amount.
func TestLedgerMatchesOp(t *testing.T) {
	pair := func(a Account, b Account, amount int64) []Entry {
		return []Entry{{Account: a, Amount: -amount}, {Account: b, Amount: amount}}
	}
	tests := []struct {
		name    string
		op      string
		amount  int64
		entries []Entry
		want    bool
	}{
		{"authorize", "authorize", 1000, pair(AccountPatient, AccountHold, 1000), true},
		{"authorize other amount", "authorize", 999, pair(AccountPatient, AccountHold, 1000), false},
		{"capture", "capture", 400, pair(AccountHold, AccountPharmacy, 400), true},
		{"capture rows as refund", "refund", 400, pair(AccountHold, AccountPharmacy, 400), false},
		{"refund", "refund", 100, pair(AccountPharmacy, AccountPatient, 100), true},
		{"void any amount", "void", 0, pair(AccountHold, AccountPatient, 600), true},
		{"capture rows as void", "void", 0, pair(AccountHold, AccountPharmacy, 400), false},
		{"authorize rows as void", "void", 0, pair(AccountPatient, AccountHold, 1000), false},
		{"unknown op", "expire", 0, pair(AccountHold, AccountPatient, 600), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ledgerMatchesOp(tc.op, tc.amount, tc.entries); got != tc.want {
				t.Errorf("ledgerMatchesOp(%q, %d) = %v, want %v", tc.op, tc.amount, got, tc.want)
			}
		})
	}
}
