package payments

import (
	"context"
	"testing"
	"time"

	"github.com/wonbyte/signa/internal/testdb"
)

// TestVoid covers the client-side release of a hold and the S4 regression
// TLC found in Payments.tla: after a void, a capture must spend from the
// remaining hold, which is zero, and be refused.
func TestVoid(t *testing.T) {
	pool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth, err := svc.Authorize(ctx, "k-auth", 1000, time.Hour)
	if err != nil {
		t.Fatalf("authorize: %v", err)
	}
	id := auth.PaymentID

	// Void an untouched hold: status voided, hold back to the patient.
	v, err := svc.Void(ctx, "k-void", id)
	if err != nil || v.Rejected || v.Status != StatusVoided {
		t.Fatalf("void = %+v, %v; want voided", v, err)
	}
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if p.Released != 1000 || p.Status != StatusVoided {
		t.Fatalf("after void: released=%d status=%s", p.Released, p.Status)
	}
	bal, err := Balances(ctx, pool, id)
	if err != nil {
		t.Fatalf("balances: %v", err)
	}
	// S3b with released: hold = 1000 - 0 - 1000 = 0, patient = 0 + 1000 - 1000 = 0.
	if bal[AccountHold] != 0 || bal[AccountPatient] != 0 || bal[AccountPharmacy] != 0 {
		t.Fatalf("balances after void = %v, want all zero", bal)
	}

	// The TLC finding: a capture after a void must be refused (S4).
	c, err := svc.Capture(ctx, "k-cap-after-void", id, 1)
	if err != nil {
		t.Fatalf("capture after void: %v", err)
	}
	if !c.Rejected {
		t.Fatalf("capture after void was accepted: %+v (S4 broken)", c)
	}

	// Void again, new key: success, no change, no new ledger rows.
	v2, err := svc.Void(ctx, "k-void-2", id)
	if err != nil || v2.Rejected || v2.Status != StatusVoided {
		t.Fatalf("second void = %+v, %v; want ok, voided", v2, err)
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM ledger_entries WHERE payment_id = $1`, [16]byte(id)).Scan(&rows); err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != 4 {
		t.Fatalf("ledger rows = %d, want 4 (authorize pair + void pair)", rows)
	}

	// Void an unknown id is a rejection, not an error.
	unknown, _ := NewPaymentID()
	u, err := svc.Void(ctx, "k-void-unknown", unknown)
	if err != nil || !u.Rejected || u.Reason != reasonNotFound {
		t.Fatalf("void unknown = %+v, %v; want not_found", u, err)
	}
}

// TestVoidAfterPartialCapture checks that a void after a partial capture
// releases only the rest, keeps the captured status, and still lets the
// captured money be refunded.
func TestVoidAfterPartialCapture(t *testing.T) {
	pool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth, err := svc.Authorize(ctx, "k-auth", 1000, time.Hour)
	if err != nil {
		t.Fatalf("authorize: %v", err)
	}
	id := auth.PaymentID
	if _, err := svc.Capture(ctx, "k-cap", id, 300); err != nil {
		t.Fatalf("capture: %v", err)
	}
	v, err := svc.Void(ctx, "k-void", id)
	if err != nil || v.Rejected || v.Status != StatusCaptured {
		t.Fatalf("void = %+v, %v; want ok with status captured", v, err)
	}
	p, _ := GetPayment(ctx, pool, id)
	if p.Released != 700 || p.Captured != 300 {
		t.Fatalf("after void: released=%d captured=%d, want 700/300", p.Released, p.Captured)
	}
	bal, _ := Balances(ctx, pool, id)
	if bal[AccountHold] != 0 || bal[AccountPharmacy] != 300 || bal[AccountPatient] != -300 {
		t.Fatalf("balances = %v", bal)
	}
	// Captured money can still be refunded. A further capture cannot happen.
	if r, err := svc.Refund(ctx, "k-ref", id, 300); err != nil || r.Rejected {
		t.Fatalf("refund after void = %+v, %v", r, err)
	}
	if c, err := svc.Capture(ctx, "k-cap-2", id, 1); err != nil || !c.Rejected {
		t.Fatalf("capture after void = %+v, %v; want rejected", c, err)
	}
}

// TestVoidAfterRefund checks that Void releases the open rest of a hold of a
// refunded payment: capture 300 of 1000, refund 100, then void. The rest
// (700) goes back to the patient, the status stays refunded, and S3b holds.
// A capture after the refund is still refused (wrong_status).
func TestVoidAfterRefund(t *testing.T) {
	pool := testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
	ctx := context.Background()
	svc := NewService(pool, time.Hour)

	auth := svcMustAuthorize(t, svc, "k-auth", 1000)
	id := auth.PaymentID
	svcMustCapture(t, svc, "k-cap", id, 300)
	svcMustRefund(t, svc, "k-ref", id, 100)

	if c, err := svc.Capture(ctx, "k-cap-after-refund", id, 1); err != nil || !c.Rejected || c.Reason != reasonWrongStatus {
		t.Fatalf("capture after refund = %+v, %v; want rejected wrong_status", c, err)
	}

	v, err := svc.Void(ctx, "k-void", id)
	if err != nil || v.Rejected || v.Status != StatusRefunded || v.Released != 700 {
		t.Fatalf("void after refund = %+v, %v; want ok, refunded, released 700", v, err)
	}
	p, err := GetPayment(ctx, pool, id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if p.Status != StatusRefunded || p.Released != 700 || p.Captured != 300 || p.Refunded != 100 {
		t.Fatalf("after void: %+v", p)
	}
	if n := svcTxnRows(t, pool, "k-void"); n != 2 {
		t.Errorf("void ledger rows = %d, want 2", n)
	}
	svcCheckS3b(t, pool, id)
}
