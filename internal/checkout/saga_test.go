package checkout

import (
	"context"
	"errors"
	"fmt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
	"github.com/wonbyte/signa/internal/testdb"
)

// The tests in this file run the saga against a real checkout database and the
// fakes in fakes_test.go. Each test starts from empty tables (testdb.Pool
// truncates them). Every test that ends in a terminal state calls assertS8.
//
// Tests skip when SIGNA_TEST_CHECKOUT_DSN is not set (see internal/testdb).

// harness bundles what a test needs: the database, the store, the runner and
// the two fakes that share one call log.
type harness struct {
	t      *testing.T
	pool   *pgxpool.Pool
	store  *Store
	runner *Runner
	pay    *fakePayments
	claims *fakeClaims
	log    *callLog
}

// newHarness opens the checkout database and wires a runner to fresh fakes.
// callTimeout is 50ms, so a hung call returns quickly.
func newHarness(t *testing.T) *harness {
	t.Helper()
	pool := testdb.Pool(t, "checkout", "checkouts", "outbox", "inbox")
	log := &callLog{}
	pay := newFakePayments(log)
	claims := newFakeClaims(log)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := NewRunner(pool, Clients{Payments: pay, Claims: claims}, 10, 50*time.Millisecond, logger)
	return &harness{t: t, pool: pool, store: NewStore(pool), runner: runner, pay: pay, claims: claims, log: log}
}

// create inserts a checkout for the standard fill with the given key and
// timeout, and fails the test unless it was created.
func (h *harness) create(key string, timeout time.Duration) *Checkout {
	h.t.Helper()
	co, created, err := h.store.Create(context.Background(), CreateRequest{
		IdempotencyKey: key,
		MemberID:       "member-1",
		NDC:            "00002-1433-80",
		Quantity:       30,
		ServiceDate:    time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC),
		IngredientCost: 5000,
		Timeout:        timeout,
	})
	if err != nil {
		h.t.Fatalf("Create %q: %v", key, err)
	}
	if !created {
		h.t.Fatalf("Create %q: created = false, want true", key)
	}
	return co
}

// advance calls Advance once and fails the test on error.
func (h *harness) advance(id CheckoutID) *Checkout {
	h.t.Helper()
	co, err := h.runner.Advance(context.Background(), id)
	if err != nil {
		h.t.Fatalf("Advance: %v", err)
	}
	return co
}

// finish calls Advance until the saga is terminal and returns the last row.
// It fails if the saga does not end within 20 steps (S7 in a single test run).
func (h *harness) finish(id CheckoutID) *Checkout {
	h.t.Helper()
	for i := 0; i < 20; i++ {
		co := h.advance(id)
		if co.State == StateDone || co.State == StateCompensated {
			return co
		}
	}
	h.t.Fatalf("saga %s did not reach a terminal state in 20 advances", id)
	return nil
}

// row reads the checkout from the store, with no lock.
func (h *harness) row(id CheckoutID) *Checkout {
	h.t.Helper()
	co, err := h.store.Get(context.Background(), id)
	if err != nil {
		h.t.Fatalf("Get %s: %v", id, err)
	}
	return co
}

// topics returns the outbox topics in the order they were written.
func (h *harness) topics() []string {
	h.t.Helper()
	rows, err := h.pool.Query(context.Background(), `SELECT topic FROM outbox ORDER BY id`)
	if err != nil {
		h.t.Fatalf("outbox query: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var topic string
		if err := rows.Scan(&topic); err != nil {
			h.t.Fatalf("outbox scan: %v", err)
		}
		out = append(out, topic)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatalf("outbox rows: %v", err)
	}
	return out
}

// want formats the expected entry of the call log for one step of co.
func want(method string, co *Checkout, step string) string {
	return fmt.Sprintf("%s %s:%s", method, co.ID, step)
}

// assertCalls fails unless the call log equals want, in order.
func (h *harness) assertCalls(want []string) {
	h.t.Helper()
	got := h.log.snapshot()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		h.t.Fatalf("calls:\n got  %q\n want %q", got, want)
	}
}

// assertS8 checks the S8 rule of spec/Saga.tla on a finished saga, against the
// fakes as the services' truth:
//
//   - Compensated: every ok reply that the fakes stored for a forward step has
//     its undo stored too (bill -> reverse, authorize -> void, capture ->
//     refund). No claim is still paid, and no payment has money held or
//     captured-but-not-refunded. Every step record is undone.
//   - Done: no undo was ever sent, every step record is done, and no claim was
//     reversed.
//
// It also checks the NoLateExec rule: a step record that is undone never has
// an ok forward reply without the undo.
func assertS8(t *testing.T, co *Checkout, pay *fakePayments, claims *fakeClaims) {
	t.Helper()

	// Every reply the fakes stored, across both services, keyed by idempotency key.
	all := map[string]recorded{}
	for k, v := range pay.snapshot() {
		all[k] = v
	}
	for k, v := range claims.snapshot() {
		all[k] = v
	}

	switch co.State {
	case StateCompensated:
		undoOf := map[string]string{keyBill: keyReverse, keyAuthorize: keyVoid, keyCapture: keyRefund}
		for key, rec := range all {
			if !rec.ok {
				continue
			}
			i := strings.LastIndex(key, ":")
			undo, forward := undoOf[key[i+1:]]
			if !forward {
				continue
			}
			if _, ok := all[key[:i]+":"+undo]; !ok {
				t.Errorf("S8: %s replied ok but %s was never sent", key, undo)
			}
		}
		claims.mu.Lock()
		for id, c := range claims.claims {
			if c.status == claimsv1.ClaimStatus_CLAIM_STATUS_PAID {
				t.Errorf("S8: claim %s is still paid after compensation", id)
			}
		}
		claims.mu.Unlock()
		pay.mu.Lock()
		for id, p := range pay.payments {
			if p.captured != p.refunded {
				t.Errorf("S8: payment %s keeps %d captured and not refunded", id, p.captured-p.refunded)
			}
			if p.authorized-p.captured-p.released != 0 {
				t.Errorf("S8: payment %s still holds %d", id, p.authorized-p.captured-p.released)
			}
		}
		pay.mu.Unlock()
		for _, step := range []StepState{co.BillStep, co.AuthorizeStep, co.CaptureStep} {
			if step != StepUndone {
				t.Errorf("S8: compensated saga has a step record %q, want undone", step)
			}
		}

	case StateDone:
		for key := range all {
			for _, undo := range []string{keyReverse, keyVoid, keyRefund} {
				if strings.HasSuffix(key, ":"+undo) {
					t.Errorf("S8: undo %s was sent in a done saga", key)
				}
			}
		}
		claims.mu.Lock()
		for id, c := range claims.claims {
			if c.status != claimsv1.ClaimStatus_CLAIM_STATUS_PAID {
				t.Errorf("S8: claim %s is %v in a done saga, want paid", id, c.status)
			}
		}
		claims.mu.Unlock()
		for _, step := range []StepState{co.BillStep, co.AuthorizeStep, co.CaptureStep} {
			if step != StepDone {
				t.Errorf("S8: done saga has a step record %q, want done", step)
			}
		}

	default:
		t.Fatalf("assertS8 needs a terminal saga, state is %q", co.State)
	}
}

// paymentCount returns how many payments the fake holds.
func paymentCount(p *fakePayments) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.payments)
}

// --- 1. Happy path ------------------------------------------------------------

// TestSagaHappyPath runs bill, authorize and capture in order. It checks the
// step record after each Advance, the copay and the deterministic keys, the
// money at the fake, the outbox events, and S8 at the end.
func TestSagaHappyPath(t *testing.T) {
	h := newHarness(t)
	co := h.create("key-happy", time.Hour)

	// One step per Advance: bill, then authorize, then capture.
	wantStates := []struct {
		bill, auth, capt StepState
		state            State
	}{
		{StepDone, StepPending, StepPending, StateRunning},
		{StepDone, StepDone, StepPending, StateRunning},
		{StepDone, StepDone, StepDone, StateDone},
	}
	for i, w := range wantStates {
		got := h.advance(co.ID)
		if got.BillStep != w.bill || got.AuthorizeStep != w.auth || got.CaptureStep != w.capt || got.State != w.state {
			t.Fatalf("advance %d: steps %s/%s/%s state %s, want %s/%s/%s %s",
				i+1, got.BillStep, got.AuthorizeStep, got.CaptureStep, got.State,
				w.bill, w.auth, w.capt, w.state)
		}
	}

	final := h.row(co.ID)
	if final.State != StateDone {
		t.Fatalf("state = %s, want done", final.State)
	}
	if final.ClaimID == nil || final.PaymentID == nil || final.PatientPay == nil {
		t.Fatalf("claim/payment/patient pay not stored: %v %v %v", final.ClaimID, final.PaymentID, final.PatientPay)
	}
	if *final.PatientPay != 1000 {
		t.Fatalf("patient pay = %d, want 1000", *final.PatientPay)
	}

	h.assertCalls([]string{
		want("Bill", co, keyBill),
		want("Authorize", co, keyAuthorize),
		want("Capture", co, keyCapture),
	})

	// The hold went to the pharmacy: 1000 authorized and 1000 captured.
	gp, err := h.pay.GetPayment(context.Background(), &paymentsv1.GetPaymentRequest{PaymentId: *final.PaymentID})
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if gp.GetPayment().GetAuthorizedMinor() != 1000 || gp.GetPayment().GetCapturedMinor() != 1000 {
		t.Fatalf("payment authorized/captured = %d/%d, want 1000/1000",
			gp.GetPayment().GetAuthorizedMinor(), gp.GetPayment().GetCapturedMinor())
	}

	if got := h.topics(); strings.Join(got, ",") != "checkout.checkout.created,checkout.checkout.done" {
		t.Fatalf("outbox topics = %v, want created then done", got)
	}
	assertS8(t, final, h.pay, h.claims)
}

// --- 2. Zero copay ------------------------------------------------------------

// TestSagaZeroCopay checks that a zero copay completes the saga on the bill
// step, with no payments call at all (S8: nothing is held anywhere).
func TestSagaZeroCopay(t *testing.T) {
	h := newHarness(t)
	h.claims.setCopay(0)
	co := h.create("key-zero", time.Hour)

	got := h.advance(co.ID)
	if got.State != StateDone {
		t.Fatalf("state after one advance = %s, want done", got.State)
	}
	if got.PaymentID != nil {
		t.Fatalf("payment id = %v, want nil (nothing charged)", *got.PaymentID)
	}
	h.assertCalls([]string{want("Bill", co, keyBill)})
	if n := paymentCount(h.pay); n != 0 {
		t.Fatalf("payments created = %d, want 0", n)
	}
	if got := h.topics(); strings.Join(got, ",") != "checkout.checkout.created,checkout.checkout.done" {
		t.Fatalf("outbox topics = %v", got)
	}
	assertS8(t, h.row(co.ID), h.pay, h.claims)
}

// --- 3. Bill refused ----------------------------------------------------------

// TestSagaBillRefused checks Abort on a refused bill: the saga compensates, the
// rejected claim is reversed (wrong_status), and no payments call is made.
func TestSagaBillRefused(t *testing.T) {
	h := newHarness(t)
	h.claims.push("Bill", refuse("outside_coverage"))
	co := h.create("key-bill-refused", time.Hour)

	got := h.advance(co.ID)
	if got.State != StateCompensating || got.BillStep != StepFailed {
		t.Fatalf("after refusal: state %s bill %s, want compensating/failed", got.State, got.BillStep)
	}
	if got.FailureReason == nil || *got.FailureReason != "outside_coverage" {
		t.Fatalf("failure reason = %v, want outside_coverage", got.FailureReason)
	}
	// The refused bill still wrote a rejected claim row, so the claim id is kept.
	if got.ClaimID == nil {
		t.Fatalf("claim id is nil, want the id of the rejected claim row")
	}

	final := h.finish(co.ID)
	if final.State != StateCompensated {
		t.Fatalf("state = %s, want compensated", final.State)
	}
	// S8: no payments call at all. Reverse answers wrong_status for the
	// rejected claim, and that is the whole undo.
	h.assertCalls([]string{
		want("Bill", co, keyBill),
		want("Reverse", co, keyReverse),
	})
	if got := h.topics(); strings.Join(got, ",") != "checkout.checkout.created,checkout.checkout.compensating,checkout.checkout.compensated" {
		t.Fatalf("outbox topics = %v", got)
	}
	assertS8(t, final, h.pay, h.claims)
}

// --- 4. Capture refused -------------------------------------------------------

// TestSagaCaptureRefused checks compensation after a refused capture. A failed
// capture is undone with no refund, then the hold is voided, then the claim is
// reversed (Saga.tla Compensate in reverse order).
func TestSagaCaptureRefused(t *testing.T) {
	h := newHarness(t)
	h.pay.push("Capture", refuse("hold_expired"))
	co := h.create("key-capture-refused", time.Hour)

	h.advance(co.ID) // bill
	h.advance(co.ID) // authorize
	got := h.advance(co.ID)
	if got.State != StateCompensating || got.CaptureStep != StepFailed {
		t.Fatalf("after capture refusal: state %s capture %s, want compensating/failed", got.State, got.CaptureStep)
	}
	if got.FailureReason == nil || *got.FailureReason != "hold_expired" {
		t.Fatalf("failure reason = %v, want hold_expired", got.FailureReason)
	}

	// Compensation, one step per Advance:
	//   1. capture is failed, so it is undone with no call (nothing was captured,
	//      so there is nothing to refund);
	//   2. authorize is done, so the hold is voided;
	//   3. bill is done, so the claim is reversed, and the saga finishes.
	afterRefusal := len(h.log.snapshot())

	got = h.advance(co.ID)
	if got.CaptureStep != StepUndone || got.State != StateCompensating {
		t.Fatalf("step 1: capture %s state %s, want undone/compensating", got.CaptureStep, got.State)
	}
	if n := len(h.log.snapshot()); n != afterRefusal {
		t.Fatalf("step 1 made %d calls, want none", n-afterRefusal)
	}

	got = h.advance(co.ID)
	if got.AuthorizeStep != StepUndone || got.State != StateCompensating {
		t.Fatalf("step 2: authorize %s state %s, want undone/compensating", got.AuthorizeStep, got.State)
	}

	got = h.advance(co.ID)
	if got.State != StateCompensated || got.BillStep != StepUndone {
		t.Fatalf("step 3: state %s bill %s, want compensated/undone", got.State, got.BillStep)
	}

	h.assertCalls([]string{
		want("Bill", co, keyBill),
		want("Authorize", co, keyAuthorize),
		want("Capture", co, keyCapture),
		want("Void", co, keyVoid),
		want("Reverse", co, keyReverse),
	})
	assertS8(t, h.row(co.ID), h.pay, h.claims)
}

// --- 5. Lost reply (Observe after a crash) ------------------------------------

// TestSagaLostReplyIsObserved checks Observe (Saga.tla): a reply lost after the
// request ran is learned by sending the same key again. Exactly one payment is
// made (S1).
func TestSagaLostReplyIsObserved(t *testing.T) {
	h := newHarness(t)
	h.pay.push("Authorize", lostReply())
	co := h.create("key-lost-reply", time.Hour)

	h.advance(co.ID) // bill

	// The authorize request runs at the fake, but the reply is lost. The
	// runner records an unknown outcome, which is not an error for Advance.
	got := h.advance(co.ID)
	if got.AuthorizeStep != StepPending || got.PaymentID != nil {
		t.Fatalf("after lost reply: authorize %s payment %v, want pending/nil", got.AuthorizeStep, got.PaymentID)
	}
	if got.Attempts != 1 || got.State != StateRunning {
		t.Fatalf("after lost reply: attempts %d state %s, want 1/running", got.Attempts, got.State)
	}
	if n := h.pay.executedCount("Authorize"); n != 1 {
		t.Fatalf("authorize executed %d times at the fake, want 1", n)
	}

	// The next pass sends the same key. The fake replays the ok reply, so the
	// step is observed as done and no second payment is made.
	got = h.advance(co.ID)
	if got.AuthorizeStep != StepDone || got.PaymentID == nil {
		t.Fatalf("after replay: authorize %s payment %v, want done/set", got.AuthorizeStep, got.PaymentID)
	}
	h.advance(co.ID) // capture
	final := h.row(co.ID)
	if final.State != StateDone {
		t.Fatalf("state = %s, want done", final.State)
	}

	if n := paymentCount(h.pay); n != 1 {
		t.Fatalf("payments created = %d, want exactly 1", n)
	}
	h.assertCalls([]string{
		want("Bill", co, keyBill),
		want("Authorize", co, keyAuthorize),
		want("Authorize", co, keyAuthorize),
		want("Capture", co, keyCapture),
	})
	assertS8(t, final, h.pay, h.claims)
}

// --- 6. Timeout and the fence (NoLateExec) ------------------------------------

// TestSagaTimeoutFence covers a bill call that hangs past the caller's patience.
// The saga times out and compensates. The bill is then pinned with its key: the
// pin either runs the bill now or replays the late first request, and the
// reversal follows. Wall-clock deadlines would make the first Advance race its
// own deadline, so the test moves deadline_at into the past with SQL after the
// hung call returns. That is what the passage of time does to the row.
func TestSagaTimeoutFence(t *testing.T) {
	tests := []struct {
		name      string
		pinReply  scripted // reply of the pinned Bill call
		wantCalls func(co *Checkout) []string
		wantClaim bool // whether a claim is reversed at the end
	}{
		{
			name:     "pin executes ok, claim is reversed",
			pinReply: execute(),
			wantCalls: func(co *Checkout) []string {
				return []string{want("Bill", co, keyBill), want("Bill", co, keyBill), want("Reverse", co, keyReverse)}
			},
			wantClaim: true,
		},
		{
			name:     "pin refused with no claim row, nothing to reverse",
			pinReply: refuse("member_not_found"),
			wantCalls: func(co *Checkout) []string {
				return []string{want("Bill", co, keyBill), want("Bill", co, keyBill)}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			// First bill call hangs (the request never reaches the service); the
			// pinned call uses the scripted reply.
			h.claims.push("Bill", hang(), tt.pinReply)
			co := h.create("key-timeout-"+strings.ReplaceAll(tt.name, " ", "-"), time.Hour)

			got := h.advance(co.ID)
			if got.Attempts != 1 || got.BillStep != StepPending || got.State != StateRunning {
				t.Fatalf("after hung call: attempts %d bill %s state %s, want 1/pending/running",
					got.Attempts, got.BillStep, got.State)
			}

			// The deadline passes while the call hangs.
			h.expireDeadline(co.ID)

			// Timeout (Saga.tla): the saga compensates. No downstream call is made
			// by this step.
			got = h.advance(co.ID)
			if got.State != StateCompensating || got.FailureReason == nil || *got.FailureReason != "timeout" {
				t.Fatalf("after timeout: state %s reason %v, want compensating/timeout", got.State, got.FailureReason)
			}
			h.assertCalls([]string{want("Bill", co, keyBill)})

			final := h.finish(co.ID)
			if final.State != StateCompensated {
				t.Fatalf("state = %s, want compensated", final.State)
			}
			h.assertCalls(tt.wantCalls(co))

			// The bill was executed exactly once, by the pin. The hung request never
			// reached the fake.
			if n := h.claims.executedCount("Bill"); n != 1 {
				t.Fatalf("bill executed %d times, want exactly 1", n)
			}

			// NoLateExec: the hung request finally arrives with the same key. The fake
			// replays the stored reply and creates nothing new.
			late, err := h.claims.Bill(context.Background(), &claimsv1.BillRequest{
				IdempotencyKey:      co.ID.String() + ":" + keyBill,
				MemberId:            "member-1",
				Ndc:                 "00002-1433-80",
				Quantity:            30,
				ServiceDate:         "2026-10-01",
				IngredientCostMinor: 5000,
			})
			if err != nil {
				t.Fatalf("late bill: %v", err)
			}
			if n := h.claims.executedCount("Bill"); n != 1 {
				t.Fatalf("late bill executed again: %d executions", n)
			}
			if final.ClaimID != nil && late.GetOutcome().GetClaim().GetId() != *final.ClaimID {
				t.Fatalf("late bill replied with claim %s, want %s",
					late.GetOutcome().GetClaim().GetId(), *final.ClaimID)
			}

			if tt.wantClaim {
				h.claims.mu.Lock()
				reversed := 0
				for _, c := range h.claims.claims {
					if c.status == claimsv1.ClaimStatus_CLAIM_STATUS_REVERSED {
						reversed++
					}
				}
				h.claims.mu.Unlock()
				if reversed != 1 {
					t.Fatalf("reversed claims = %d, want 1", reversed)
				}
			}
			assertS8(t, final, h.pay, h.claims)
		})
	}
}

// TestSagaFenceOnPayments covers the fence on the two payment steps. A hung
// authorize or capture may or may not have landed, so compensation pins it with
// its key before it undoes it. The deadline is moved into the past with SQL once
// the hung call has returned, the same as in TestSagaTimeoutFence.
func TestSagaFenceOnPayments(t *testing.T) {
	t.Run("authorize hangs, pinned and voided", func(t *testing.T) {
		h := newHarness(t)
		h.pay.push("Authorize", hang())
		co := h.create("key-fence-authorize", time.Hour)

		h.advance(co.ID) // bill
		got := h.advance(co.ID)
		if got.AuthorizeStep != StepPending || got.Attempts != 1 {
			t.Fatalf("after hung authorize: step %s attempts %d, want pending/1", got.AuthorizeStep, got.Attempts)
		}
		h.expireDeadline(co.ID)

		// Capture was never sent (no payment id), so it is undone with no call.
		// Authorize is pinned, which creates the hold, and the hold is voided.
		// Then bill is reversed.
		final := h.finish(co.ID)
		if final.State != StateCompensated {
			t.Fatalf("state = %s, want compensated", final.State)
		}
		h.assertCalls([]string{
			want("Bill", co, keyBill),
			want("Authorize", co, keyAuthorize), // hung
			want("Authorize", co, keyAuthorize), // pinned
			want("Void", co, keyVoid),
			want("Reverse", co, keyReverse),
		})
		if n := paymentCount(h.pay); n != 1 {
			t.Fatalf("payments created = %d, want 1 (the pinned one)", n)
		}
		assertS8(t, final, h.pay, h.claims)
	})

	t.Run("capture hangs, pinned and refunded", func(t *testing.T) {
		h := newHarness(t)
		h.pay.push("Capture", hang())
		co := h.create("key-fence-capture", time.Hour)

		h.advance(co.ID) // bill
		h.advance(co.ID) // authorize
		got := h.advance(co.ID)
		if got.CaptureStep != StepPending || got.Attempts != 1 {
			t.Fatalf("after hung capture: step %s attempts %d, want pending/1", got.CaptureStep, got.Attempts)
		}
		h.expireDeadline(co.ID)

		// The capture is pinned: it runs now, then the captured copay is refunded.
		// The hold has nothing left, so the void is a no-op success.
		final := h.finish(co.ID)
		if final.State != StateCompensated {
			t.Fatalf("state = %s, want compensated", final.State)
		}
		h.assertCalls([]string{
			want("Bill", co, keyBill),
			want("Authorize", co, keyAuthorize),
			want("Capture", co, keyCapture), // hung
			want("Capture", co, keyCapture), // pinned
			want("Refund", co, keyRefund),
			want("Void", co, keyVoid),
			want("Reverse", co, keyReverse),
		})
		if n := h.pay.executedCount("Capture"); n != 1 {
			t.Fatalf("capture executed %d times, want exactly 1", n)
		}
		assertS8(t, final, h.pay, h.claims)
	})
}

// expireDeadline moves the saga deadline into the past on the database clock,
// the same as the passage of time would. Used after a hung call has returned.
func (h *harness) expireDeadline(id CheckoutID) {
	h.t.Helper()
	if _, err := h.pool.Exec(context.Background(),
		`UPDATE checkouts SET deadline_at = now() - interval '1 second' WHERE id = $1`, [16]byte(id)); err != nil {
		h.t.Fatalf("expire deadline: %v", err)
	}
}

// --- 7. Transport error backoff -----------------------------------------------

// TestSagaTransportBackoff checks that unknown outcomes count as attempts and
// set the backoff on the Postgres clock, and that Advance ignores next_attempt_at.
func TestSagaTransportBackoff(t *testing.T) {
	h := newHarness(t)
	h.claims.push("Bill", unavailable(), unavailable())
	co := h.create("key-backoff", time.Hour)

	got := h.advance(co.ID)
	if got.Attempts != 1 || got.BillStep != StepPending {
		t.Fatalf("after 1st failure: attempts %d bill %s, want 1/pending", got.Attempts, got.BillStep)
	}
	// The next attempt is pushed back by the backoff, measured on the Postgres
	// clock: next_attempt_at and updated_at come from the same transaction.
	if d := got.NextAttemptAt.Sub(got.UpdatedAt); d != backoff(1) {
		t.Fatalf("backoff after 1 failure = %s, want %s", d, backoff(1))
	}

	got = h.advance(co.ID)
	if got.Attempts != 2 || got.BillStep != StepPending {
		t.Fatalf("after 2nd failure: attempts %d bill %s, want 2/pending", got.Attempts, got.BillStep)
	}

	// Advance ignores next_attempt_at, so the saga runs now without waiting.
	final := h.finish(co.ID)
	if final.State != StateDone {
		t.Fatalf("state = %s, want done", final.State)
	}
	// Attempts counts unknown outcomes of the current step only, so it went
	// back to zero when the bill was finally decided.
	if final.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0 after the step was decided", final.Attempts)
	}
	h.assertCalls([]string{
		want("Bill", co, keyBill),
		want("Bill", co, keyBill),
		want("Bill", co, keyBill),
		want("Authorize", co, keyAuthorize),
		want("Capture", co, keyCapture),
	})
	assertS8(t, final, h.pay, h.claims)
}

// TestBackoff checks the retry schedule: 100ms * 2^attempts, capped at 10s.
func TestBackoff(t *testing.T) {
	tests := []struct {
		attempts int
		want     time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{6, 6400 * time.Millisecond},
		{7, 10 * time.Second},
		{50, 10 * time.Second},
	}
	for _, tt := range tests {
		if got := backoff(tt.attempts); got != tt.want {
			t.Errorf("backoff(%d) = %s, want %s", tt.attempts, got, tt.want)
		}
	}
}

// --- 8. Concurrency -----------------------------------------------------------

// TestSagaConcurrentAdvance pushes one saga from eight goroutines at once. Each
// downstream key must run exactly once, and the saga must still end in a
// consistent state (S8).
func TestSagaConcurrentAdvance(t *testing.T) {
	h := newHarness(t)
	co := h.create("key-concurrent", time.Hour)

	// Eight goroutines push the same saga at once. SKIP LOCKED means a goroutine
	// that finds the row locked returns the current row instead of waiting.
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers*3)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				if _, err := h.runner.Advance(context.Background(), co.ID); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent Advance: %v", err)
	}

	final := h.finish(co.ID)
	if final.State != StateDone {
		t.Fatalf("state = %s, want done", final.State)
	}

	// Every key ran at most once: no concurrent double execution.
	seen := map[string]int{}
	for _, c := range h.log.snapshot() {
		seen[c]++
	}
	for c, n := range seen {
		if n != 1 {
			t.Errorf("call %q made %d times, want 1", c, n)
		}
	}
	assertS8(t, final, h.pay, h.claims)
}

// --- 9. RunOnce ---------------------------------------------------------------

// TestSagaRunOnce checks that RunOnce advances only the runnable sagas, one step
// each per pass, and ignores terminal rows.
func TestSagaRunOnce(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	var ids []CheckoutID
	for i := 0; i < 3; i++ {
		ids = append(ids, h.create(fmt.Sprintf("key-runonce-%d", i), time.Hour).ID)
	}
	// One row that is already done and must be ignored.
	doneRow := h.create("key-runonce-done", time.Hour)
	if _, err := h.pool.Exec(ctx,
		`UPDATE checkouts SET state = 'done', bill_step = 'done', authorize_step = 'done', capture_step = 'done'
		  WHERE id = $1`, [16]byte(doneRow.ID)); err != nil {
		t.Fatalf("mark done: %v", err)
	}

	// Three passes: bill, authorize, capture. Each pass touches the three
	// runnable sagas once. A fourth pass finds nothing.
	for pass, wantN := range []int{3, 3, 3, 0} {
		n, err := h.runner.RunOnce(ctx)
		if err != nil {
			t.Fatalf("RunOnce pass %d: %v", pass+1, err)
		}
		if n != wantN {
			t.Fatalf("RunOnce pass %d = %d, want %d", pass+1, n, wantN)
		}
	}
	for _, id := range ids {
		if co := h.row(id); co.State != StateDone {
			t.Errorf("saga %s state = %s, want done", id, co.State)
		}
	}
	if co := h.row(doneRow.ID); co.State != StateDone || co.Attempts != 0 {
		t.Errorf("done row changed: state %s attempts %d", co.State, co.Attempts)
	}
	if n := len(h.log.snapshot()); n != 9 {
		t.Errorf("calls = %d, want 9 (three per runnable saga)", n)
	}
}

// --- 10. Store.Create idempotency, validation, Get, Advance on unknown id -----

// TestStoreCreateIdempotency checks the edge of S1: a repeated key with the same
// request replays the checkout, a reused key with a different request is refused,
// and only one created event is written.
func TestStoreCreateIdempotency(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	base := CreateRequest{
		IdempotencyKey: "key-create",
		MemberID:       "member-1",
		NDC:            "00002-1433-80",
		Quantity:       30,
		ServiceDate:    time.Date(2026, 10, 1, 9, 30, 0, 0, time.UTC),
		IngredientCost: 5000,
		Timeout:        time.Hour,
	}

	first, created, err := h.store.Create(ctx, base)
	if err != nil || !created {
		t.Fatalf("first create: created %v err %v", created, err)
	}

	// Same key and same request, with a different time of day and timeout: this
	// is the same request, so the first checkout comes back.
	again := base
	again.ServiceDate = time.Date(2026, 10, 1, 18, 0, 0, 0, time.UTC)
	again.Timeout = 2 * time.Hour
	second, created, err := h.store.Create(ctx, again)
	if err != nil {
		t.Fatalf("second create: %v", err)
	}
	if created {
		t.Fatalf("second create reported created = true")
	}
	if second.ID != first.ID {
		t.Fatalf("second create id %s, want %s", second.ID, first.ID)
	}

	// Same key, different quantity: a different request, which is refused.
	other := base
	other.Quantity = 60
	if _, _, err := h.store.Create(ctx, other); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("reused key: err %v, want ErrKeyReused", err)
	}

	// One created event, however many times the key was posted.
	n := 0
	for _, topic := range h.topics() {
		if topic == topicCreated {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("created events = %d, want 1", n)
	}

	got, err := h.store.Get(ctx, first.ID)
	if err != nil || got.ID != first.ID || got.State != StateRunning {
		t.Fatalf("Get: %v %+v", err, got)
	}
	if _, err := h.store.Get(ctx, CheckoutID{1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get unknown: err %v, want ErrNotFound", err)
	}
	if _, err := h.runner.Advance(ctx, CheckoutID{1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Advance unknown: err %v, want ErrNotFound", err)
	}
}

// TestStoreCreateValidation checks that every malformed CreateRequest is refused
// with ErrInvalidRequest before anything is written.
func TestStoreCreateValidation(t *testing.T) {
	valid := CreateRequest{
		IdempotencyKey: "k",
		MemberID:       "m",
		NDC:            "n",
		Quantity:       1,
		ServiceDate:    time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC),
		IngredientCost: 1,
		Timeout:        time.Minute,
	}
	tests := []struct {
		name   string
		mutate func(*CreateRequest)
	}{
		{"empty key", func(r *CreateRequest) { r.IdempotencyKey = "" }},
		{"empty member", func(r *CreateRequest) { r.MemberID = "" }},
		{"empty ndc", func(r *CreateRequest) { r.NDC = "" }},
		{"zero quantity", func(r *CreateRequest) { r.Quantity = 0 }},
		{"negative quantity", func(r *CreateRequest) { r.Quantity = -3 }},
		{"zero service date", func(r *CreateRequest) { r.ServiceDate = time.Time{} }},
		{"zero cost", func(r *CreateRequest) { r.IngredientCost = 0 }},
		{"negative cost", func(r *CreateRequest) { r.IngredientCost = -1 }},
		{"zero timeout", func(r *CreateRequest) { r.Timeout = 0 }},
	}
	h := newHarness(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := valid
			tt.mutate(&req)
			if _, _, err := h.store.Create(context.Background(), req); !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
		})
	}
}

// --- ID format ----------------------------------------------------------------

// TestCheckoutIDRoundTrip checks the canonical form of CheckoutID: a v4 uuid
// that parses back to the same bytes, and rejects malformed input.
func TestCheckoutIDRoundTrip(t *testing.T) {
	id, err := NewCheckoutID()
	if err != nil {
		t.Fatalf("NewCheckoutID: %v", err)
	}
	s := id.String()
	if len(s) != 36 || s[14] != '4' || !strings.ContainsRune("89ab", rune(s[19])) {
		t.Fatalf("id %q is not a v4 uuid", s)
	}
	back, err := ParseCheckoutID(s)
	if err != nil || back != id {
		t.Fatalf("round trip: %v %s != %s", err, back, id)
	}
	if _, err := ParseCheckoutID(strings.ToUpper(s)); err != nil {
		t.Fatalf("upper case rejected: %v", err)
	}
	bad := map[string]string{
		"empty":     "",
		"too short": s[:35],
		"too long":  s + "0",
		"no dash":   s[:8] + "x" + s[9:],
		"not hex":   "zzzzzzzz" + s[8:],
	}
	for name, in := range bad {
		if _, err := ParseCheckoutID(in); err == nil {
			t.Errorf("ParseCheckoutID %s (%q) accepted", name, in)
		}
	}
}

// TestSagaPermanentErrorFailsStep checks that a permanent gRPC error from a
// downstream service (InvalidArgument) fails the step and compensates,
// instead of being retried forever. Retrying forever would break S7.
func TestSagaPermanentErrorFailsStep(t *testing.T) {
	h := newHarness(t)
	h.pay.push("Authorize", permanent())
	co := h.create("key-permanent", time.Hour)

	final := h.finish(co.ID)
	if final.State != StateCompensated {
		t.Fatalf("state = %s, want compensated", final.State)
	}
	if final.FailureReason == nil || *final.FailureReason != "authorize_error:InvalidArgument" {
		t.Fatalf("failure reason = %v, want authorize_error:InvalidArgument", final.FailureReason)
	}
	if final.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0: a permanent error is not an unknown outcome", final.Attempts)
	}
	// The failed authorize never ran, so there is no payment to void; the
	// paid claim is reversed. Bill, the refused Authorize, then Reverse.
	h.assertCalls([]string{
		want("Bill", co, keyBill),
		want("Authorize", co, keyAuthorize),
		want("Reverse", co, keyReverse),
	})
	assertS8(t, final, h.pay, h.claims)
}

// TestKnownNotRun is the table for the error classification: which errors
// prove that a forward call did nothing, given how many earlier tries of the
// same call ended with an unknown outcome.
func TestKnownNotRun(t *testing.T) {
	cases := []struct {
		name         string
		err          error
		priorUnknown int
		want         bool
		wantPin      bool
	}{
		{"invalid argument, first try", status.Error(codes.InvalidArgument, "x"), 0, true, true},
		{"invalid argument after an unknown outcome", status.Error(codes.InvalidArgument, "x"), 3, true, true},
		{"out of range", status.Error(codes.OutOfRange, "x"), 1, true, true},
		{"unauthenticated, first try", status.Error(codes.Unauthenticated, "x"), 0, true, false},
		{"unauthenticated after an unknown outcome", status.Error(codes.Unauthenticated, "x"), 1, false, false},
		{"permission denied after an unknown outcome", status.Error(codes.PermissionDenied, "x"), 2, false, false},
		{"unimplemented, first try", status.Error(codes.Unimplemented, "x"), 0, true, false},
		{"failed precondition after an unknown outcome", status.Error(codes.FailedPrecondition, "x"), 1, false, false},
		{"unavailable", status.Error(codes.Unavailable, "x"), 0, false, false},
		{"deadline", status.Error(codes.DeadlineExceeded, "x"), 0, false, false},
		{"internal", status.Error(codes.Internal, "x"), 0, false, false},
		{"plain error", errors.New("x"), 0, false, false},
		{"context canceled", context.Canceled, 0, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := knownNotRun(c.err, c.priorUnknown); got != c.want {
				t.Fatalf("knownNotRun = %v, want %v", got, c.want)
			}
			if got := pinRefused(c.err); got != c.wantPin {
				t.Fatalf("pinRefused = %v, want %v", got, c.wantPin)
			}
		})
	}
}

// TestSagaEnvRefusalAfterLostReply is the regression test for the review
// finding: the capture lands but its reply is lost, and the retry is refused
// by the environment (Unauthenticated from an auth layer in front of
// payments). The refusal says nothing about the first try, so the step must
// stay pending and be retried, and the saga must end done with exactly one
// capture. The old code marked the step failed, skipped it in compensation,
// and ended "compensated" with the copay still captured (S8 broken).
func TestSagaEnvRefusalAfterLostReply(t *testing.T) {
	h := newHarness(t)
	h.pay.push("Capture", lostReply())
	co := h.create("key-env-after-lost", time.Hour)

	h.advance(co.ID) // bill
	h.advance(co.ID) // authorize
	got := h.advance(co.ID)
	if got.CaptureStep != StepPending || got.Attempts != 1 || got.State != StateRunning {
		t.Fatalf("after lost reply: capture %s attempts %d state %s, want pending/1/running",
			got.CaptureStep, got.Attempts, got.State)
	}
	// Only the retry meets the broken environment.
	h.pay.pushGate("Capture", codes.Unauthenticated)
	got = h.advance(co.ID)
	if got.CaptureStep != StepPending || got.Attempts != 2 || got.State != StateRunning {
		t.Fatalf("after env refusal: capture %s attempts %d state %s, want pending/2/running",
			got.CaptureStep, got.Attempts, got.State)
	}

	final := h.finish(co.ID)
	if final.State != StateDone {
		t.Fatalf("state = %s, want done", final.State)
	}
	if n := h.pay.executedCount("Capture"); n != 1 {
		t.Fatalf("capture executed %d times, want 1", n)
	}
	if n := h.pay.executedCount("Refund"); n != 0 {
		t.Fatalf("refund executed %d times, want 0", n)
	}
	assertS8(t, final, h.pay, h.claims)
}

// TestSagaEnvRefusalAfterLostReplyTimesOut covers the same fault when the
// environment stays broken until the deadline: compensation pins the pending
// capture, learns it landed, and refunds it. The saga ends compensated with
// nothing captured (S8).
func TestSagaEnvRefusalAfterLostReplyTimesOut(t *testing.T) {
	h := newHarness(t)
	h.pay.push("Capture", lostReply())
	co := h.create("key-env-timeout", time.Hour)

	h.advance(co.ID) // bill
	h.advance(co.ID) // authorize
	h.advance(co.ID) // capture lands, reply lost
	h.pay.pushGate("Capture", codes.Unauthenticated)
	if got := h.advance(co.ID); got.CaptureStep != StepPending { // retry refused by the environment
		t.Fatalf("after env refusal: capture %s, want pending", got.CaptureStep)
	}
	h.expireDeadline(co.ID)

	final := h.finish(co.ID)
	if final.State != StateCompensated {
		t.Fatalf("state = %s, want compensated", final.State)
	}
	if n := h.pay.executedCount("Refund"); n != 1 {
		t.Fatalf("refund executed %d times, want 1: the landed capture must be refunded", n)
	}
	assertS8(t, final, h.pay, h.claims)
}

// TestSagaEnvRefusalFirstTryFailsStep: an environment refusal on the FIRST
// try of a call proves nothing ran, so the step fails at once and the saga
// compensates without waiting for the deadline.
func TestSagaEnvRefusalFirstTryFailsStep(t *testing.T) {
	h := newHarness(t)
	h.pay.pushGate("Authorize", codes.PermissionDenied)
	co := h.create("key-env-first", time.Hour)

	final := h.finish(co.ID)
	if final.State != StateCompensated {
		t.Fatalf("state = %s, want compensated", final.State)
	}
	if final.FailureReason == nil || *final.FailureReason != "authorize_error:PermissionDenied" {
		t.Fatalf("failure reason = %v, want authorize_error:PermissionDenied", final.FailureReason)
	}
	assertS8(t, final, h.pay, h.claims)
}

// TestSagaPinRefusedIsUndone: a pending step whose pin is refused by request
// validation never ran, so compensation undoes it with no further call
// instead of retrying the bad request forever (S7).
func TestSagaPinRefusedIsUndone(t *testing.T) {
	h := newHarness(t)
	h.pay.push("Capture", hang(), permanent())
	co := h.create("key-pin-refused", time.Hour)

	h.advance(co.ID) // bill
	h.advance(co.ID) // authorize
	got := h.advance(co.ID)
	if got.CaptureStep != StepPending {
		t.Fatalf("after hung capture: capture %s, want pending", got.CaptureStep)
	}
	h.expireDeadline(co.ID)

	final := h.finish(co.ID)
	if final.State != StateCompensated {
		t.Fatalf("state = %s, want compensated", final.State)
	}
	if n := h.pay.executedCount("Refund"); n != 0 {
		t.Fatalf("refund executed %d times, want 0: the capture never ran", n)
	}
	assertS8(t, final, h.pay, h.claims)
}

// TestAdvanceUntilBlocked checks that a kick runs every step it can at once:
// a clean saga ends done in one call, and a saga whose call has an unknown
// outcome stops there and leaves the retry to the runner.
func TestAdvanceUntilBlocked(t *testing.T) {
	t.Run("clean saga ends in one call", func(t *testing.T) {
		h := newHarness(t)
		co := h.create("key-until-done", time.Hour)
		got, err := h.runner.AdvanceUntilBlocked(context.Background(), co.ID, 8)
		if err != nil {
			t.Fatalf("AdvanceUntilBlocked: %v", err)
		}
		if got.State != StateDone {
			t.Fatalf("state = %s, want done", got.State)
		}
		assertS8(t, got, h.pay, h.claims)
	})
	t.Run("unknown outcome stops the kick", func(t *testing.T) {
		h := newHarness(t)
		h.pay.push("Authorize", unavailable())
		co := h.create("key-until-blocked", time.Hour)
		got, err := h.runner.AdvanceUntilBlocked(context.Background(), co.ID, 8)
		if err != nil {
			t.Fatalf("AdvanceUntilBlocked: %v", err)
		}
		if got.State != StateRunning || got.BillStep != StepDone || got.AuthorizeStep != StepPending || got.Attempts != 1 {
			t.Fatalf("got state %s bill %s authorize %s attempts %d, want running/done/pending/1",
				got.State, got.BillStep, got.AuthorizeStep, got.Attempts)
		}
		h.assertCalls([]string{want("Bill", co, keyBill), want("Authorize", co, keyAuthorize)})
	})
	t.Run("max steps bounds the kick", func(t *testing.T) {
		h := newHarness(t)
		co := h.create("key-until-max", time.Hour)
		got, err := h.runner.AdvanceUntilBlocked(context.Background(), co.ID, 1)
		if err != nil {
			t.Fatalf("AdvanceUntilBlocked: %v", err)
		}
		if got.BillStep != StepDone || got.AuthorizeStep != StepPending {
			t.Fatalf("got bill %s authorize %s, want done/pending after one step", got.BillStep, got.AuthorizeStep)
		}
	})
}

// TestRunOnceParallel checks that one slow downstream service does not
// serialize the batch: four sagas whose bill call hangs for the whole call
// timeout finish one pass in about one timeout, not four.
func TestRunOnceParallel(t *testing.T) {
	h := newHarness(t)
	const callTimeout = 300 * time.Millisecond
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := NewRunner(h.pool, Clients{Payments: h.pay, Claims: h.claims}, 10, callTimeout, logger).WithParallel(4)
	h.claims.push("Bill", hang(), hang(), hang(), hang())
	for i := 0; i < 4; i++ {
		h.create(fmt.Sprintf("key-parallel-%d", i), time.Hour)
	}

	start := time.Now()
	touched, err := runner.RunOnce(context.Background())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if touched != 4 {
		t.Fatalf("touched = %d, want 4", touched)
	}
	// One after another it would take at least 4 * callTimeout.
	if elapsed >= 3*callTimeout {
		t.Fatalf("RunOnce took %s, want well under %s: the sagas ran one after another", elapsed, 4*callTimeout)
	}
}

// TestWithParallelClamps checks the lower bound of WithParallel.
func TestWithParallelClamps(t *testing.T) {
	r := NewRunner(nil, Clients{}, 1, time.Second, nil)
	if r.parallel != defaultParallel {
		t.Fatalf("default parallel = %d, want %d", r.parallel, defaultParallel)
	}
	if got := r.WithParallel(0).parallel; got != 1 {
		t.Fatalf("WithParallel(0) = %d, want 1", got)
	}
}
