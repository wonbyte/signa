package checkout

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
)

// The fakes below stand in for the payments and claims services. They are
// idempotent per key, the same as the real services (their rule S1): the first
// reply under a key is stored and replayed for every later call with that key.
// The saga relies on exactly that property, so the fakes must have it too.
//
// Each method can be scripted per method name with a queue of behaviours. A
// behaviour applies to the next call that is not a replay:
//
//   - execute: run the real (semantic) behaviour and store the reply.
//   - refuse: store a business refusal with the scripted reason.
//   - unavailable: the request never reaches the service. Error, nothing stored.
//   - lostReply: the request runs and is stored, but the reply is lost. Error.
//   - hang: the request never reaches the service. Block until the caller's
//     context ends, which is how a slow downstream call looks to the saga.
//
// When the queue is empty the behaviour is execute, so a test scripts only the
// faults it cares about.

// replyKind names one scripted behaviour of a fake method.
type replyKind int

const (
	// replyExecute runs the semantic behaviour of the fake and stores its reply.
	replyExecute replyKind = iota

	// replyRefuse stores a business refusal with the scripted reason.
	replyRefuse

	// replyUnavailable fails with a transport error. The request never reached
	// the service, so nothing is stored.
	replyUnavailable

	// replyLostReply runs the request and stores its reply, then fails with a
	// transport error. The service did the work, but the caller never learned.
	replyLostReply

	// replyHang blocks until the caller's context is done. The request never
	// reached the service, so nothing is stored.
	replyHang

	// replyPermanent fails with codes.InvalidArgument. The service refused the
	// request before doing any work, so nothing is stored. Repeating the same
	// request would fail the same way.
	replyPermanent
)

// scripted is one entry of a method queue.
type scripted struct {
	kind   replyKind
	reason string
}

// execute is the scripted behaviour "run normally".
func execute() scripted { return scripted{kind: replyExecute} }

// refuse is the scripted behaviour "refuse with reason".
func refuse(reason string) scripted { return scripted{kind: replyRefuse, reason: reason} }

// unavailable is the scripted behaviour "transport error, request not received".
func unavailable() scripted { return scripted{kind: replyUnavailable} }

// lostReply is the scripted behaviour "request executed, reply lost".
func lostReply() scripted { return scripted{kind: replyLostReply} }

// hang is the scripted behaviour "block until the caller gives up".
func hang() scripted { return scripted{kind: replyHang} }

// permanent is the scripted behaviour "InvalidArgument, request refused".
func permanent() scripted { return scripted{kind: replyPermanent} }

// recorded is one stored reply: the method that produced it, whether it was an
// ok reply (not a refusal), and the reply itself.
type recorded struct {
	method string
	ok     bool
	reply  any
}

// keyedReplies holds the replay store, the scripted queues and the mutex that
// also guards the domain state of a fake. One mutex keeps the store and the
// state consistent, and the execute closures run with it held.
type keyedReplies struct {
	mu sync.Mutex

	// replies maps an idempotency key to the first reply stored under it.
	replies map[string]recorded

	// queues maps a method name to the scripted behaviours still to come.
	queues map[string][]scripted

	// gates maps a method name to gRPC codes returned by something IN FRONT
	// of the service (an auth layer, a mesh, a rollout). A gate applies to the
	// next call whether or not its key was already stored, because the
	// request never reaches the replay store. Nil until pushGate is used.
	gates map[string][]codes.Code
}

// pushGate makes the next calls of method fail with these codes, one per
// call, before the replay store is consulted. It models an environment
// refusal (for example Unauthenticated) that can hit a retry of a request
// that already landed.
func (k *keyedReplies) pushGate(method string, cs ...codes.Code) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.gates == nil {
		k.gates = map[string][]codes.Code{}
	}
	k.gates[method] = append(k.gates[method], cs...)
}

// push appends scripted behaviours for method, in order.
func (k *keyedReplies) push(method string, steps ...scripted) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.queues[method] = append(k.queues[method], steps...)
}

// nextLocked pops the next behaviour for method, or execute when the queue is
// empty. The caller holds k.mu.
func (k *keyedReplies) nextLocked(method string) scripted {
	q := k.queues[method]
	if len(q) == 0 {
		return execute()
	}
	k.queues[method] = q[1:]
	return q[0]
}

// snapshot copies the whole reply store, so a test can iterate it without
// holding the lock.
func (k *keyedReplies) snapshot() map[string]recorded {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make(map[string]recorded, len(k.replies))
	for key, rec := range k.replies {
		out[key] = rec
	}
	return out
}

// executedCount returns how many keys were executed for method. Each key is
// stored once, so the count is the number of executions of that method.
func (k *keyedReplies) executedCount(method string) int {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := 0
	for _, rec := range k.replies {
		if rec.method == method {
			n++
		}
	}
	return n
}

// outcome is the part of the generated Outcome messages that runKeyed uses.
type outcome interface {
	GetRejected() bool
}

// runKeyed is the one place where a fake's idempotency and scripted faults are
// implemented. A stored key replays its reply and consumes no script. For a
// fresh key the next scripted behaviour runs. run executes the semantic
// behaviour and refusal builds a refusal of a scripted reason; both are called
// with k.mu held, so they may touch the fake's domain state directly.
func runKeyed[O outcome](ctx context.Context, k *keyedReplies, method, key string, run func() O, refusal func(string) O) (O, error) {
	var zero O

	k.mu.Lock()
	if g := k.gates[method]; len(g) > 0 {
		// The gate sits in front of the service: the request is refused
		// before the replay store, and nothing is stored or consumed.
		k.gates[method] = g[1:]
		k.mu.Unlock()
		return zero, status.Error(g[0], "fake: refused in front of the service")
	}
	if rec, ok := k.replies[key]; ok {
		// Replay: the first reply under this key is the reply, forever (S1).
		k.mu.Unlock()
		return rec.reply.(O), nil
	}
	step := k.nextLocked(method)

	switch step.kind {
	case replyHang:
		// The request never reaches the service. Wait without the lock, so
		// other calls keep running, until the caller's context ends.
		k.mu.Unlock()
		<-ctx.Done()
		return zero, ctx.Err()
	case replyUnavailable:
		k.mu.Unlock()
		return zero, status.Error(codes.Unavailable, "fake: connection refused")
	case replyPermanent:
		k.mu.Unlock()
		return zero, status.Error(codes.InvalidArgument, "fake: bad request")
	}

	var out O
	if step.kind == replyRefuse {
		out = refusal(step.reason)
	} else {
		out = run()
	}
	k.replies[key] = recorded{method: method, ok: !out.GetRejected(), reply: out}
	k.mu.Unlock()

	if step.kind == replyLostReply {
		return zero, status.Error(codes.Unavailable, "fake: reply lost")
	}
	return out, nil
}

// callLog is the ordered list of every call made to either fake. Sharing one
// log between the fakes lets a test assert the order across services.
type callLog struct {
	mu    sync.Mutex
	calls []string
}

// add records one call as "<Method> <key>", before the fake decides anything.
func (l *callLog) add(method, key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, method+" "+key)
}

// snapshot returns the calls in the order they were made.
func (l *callLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

// newFakeID returns a random UUID string. The services use uuids for payment
// and claim ids, and the saga stores them in uuid columns, so the fakes must
// return real uuids.
func newFakeID() string {
	id, err := NewCheckoutID()
	if err != nil {
		panic(err)
	}
	return id.String()
}

// fakePayment is the domain state of one payment at the fake.
type fakePayment struct {
	authorized int64
	captured   int64
	refunded   int64
	released   int64
}

// fakePayments implements paymentsv1.PaymentsServiceClient. It follows the
// semantics of internal/payments closely enough for the saga: holds, captures,
// refunds, voids, and the refusals the saga reacts to.
type fakePayments struct {
	keyedReplies

	// log is the shared call log.
	log *callLog

	// payments is the domain state, guarded by keyedReplies.mu.
	payments map[string]*fakePayment
}

// newFakePayments returns a fake payments service with no payments.
func newFakePayments(log *callLog) *fakePayments {
	return &fakePayments{keyedReplies: keyedReplies{replies: map[string]recorded{}, queues: map[string][]scripted{}}, log: log, payments: map[string]*fakePayment{}}
}

// payRefusal builds a refused payments Outcome.
func payRefusal(reason string) *paymentsv1.Outcome {
	return &paymentsv1.Outcome{Rejected: true, Reason: reason}
}

// paymentOutcome builds the ok Outcome for payment id from the domain state.
// The caller holds the lock.
func (f *fakePayments) paymentOutcome(id string) *paymentsv1.Outcome {
	p := f.payments[id]
	return &paymentsv1.Outcome{Payment: &paymentsv1.Payment{
		Id:              id,
		AuthorizedMinor: p.authorized,
		CapturedMinor:   p.captured,
		RefundedMinor:   p.refunded,
		ReleasedMinor:   p.released,
	}}
}

// Authorize puts the amount on hold under a new payment id.
func (f *fakePayments) Authorize(ctx context.Context, in *paymentsv1.AuthorizeRequest, _ ...grpc.CallOption) (*paymentsv1.AuthorizeResponse, error) {
	f.log.add("Authorize", in.GetIdempotencyKey())
	out, err := runKeyed(ctx, &f.keyedReplies, "Authorize", in.GetIdempotencyKey(),
		func() *paymentsv1.Outcome {
			id := newFakeID()
			f.payments[id] = &fakePayment{authorized: in.GetAmountMinor()}
			return f.paymentOutcome(id)
		},
		payRefusal)
	if err != nil {
		return nil, err
	}
	return &paymentsv1.AuthorizeResponse{Outcome: out}, nil
}

// Capture moves the amount from the hold to the pharmacy.
func (f *fakePayments) Capture(ctx context.Context, in *paymentsv1.CaptureRequest, _ ...grpc.CallOption) (*paymentsv1.CaptureResponse, error) {
	f.log.add("Capture", in.GetIdempotencyKey())
	out, err := runKeyed(ctx, &f.keyedReplies, "Capture", in.GetIdempotencyKey(),
		func() *paymentsv1.Outcome {
			p := f.payments[in.GetPaymentId()]
			if p == nil {
				return payRefusal("not_found")
			}
			if in.GetAmountMinor() > p.authorized-p.captured-p.released {
				return payRefusal("insufficient_authorization")
			}
			p.captured += in.GetAmountMinor()
			return f.paymentOutcome(in.GetPaymentId())
		},
		payRefusal)
	if err != nil {
		return nil, err
	}
	return &paymentsv1.CaptureResponse{Outcome: out}, nil
}

// Refund moves the amount from the pharmacy back to the patient.
func (f *fakePayments) Refund(ctx context.Context, in *paymentsv1.RefundRequest, _ ...grpc.CallOption) (*paymentsv1.RefundResponse, error) {
	f.log.add("Refund", in.GetIdempotencyKey())
	out, err := runKeyed(ctx, &f.keyedReplies, "Refund", in.GetIdempotencyKey(),
		func() *paymentsv1.Outcome {
			p := f.payments[in.GetPaymentId()]
			if p == nil {
				return payRefusal("not_found")
			}
			if p.captured == 0 {
				return payRefusal("wrong_status")
			}
			if p.refunded+in.GetAmountMinor() > p.captured {
				return payRefusal("insufficient_capture")
			}
			p.refunded += in.GetAmountMinor()
			return f.paymentOutcome(in.GetPaymentId())
		},
		payRefusal)
	if err != nil {
		return nil, err
	}
	return &paymentsv1.RefundResponse{Outcome: out}, nil
}

// Void releases whatever is still on hold. It always succeeds on an existing
// payment, including when nothing is left to release.
func (f *fakePayments) Void(ctx context.Context, in *paymentsv1.VoidRequest, _ ...grpc.CallOption) (*paymentsv1.VoidResponse, error) {
	f.log.add("Void", in.GetIdempotencyKey())
	out, err := runKeyed(ctx, &f.keyedReplies, "Void", in.GetIdempotencyKey(),
		func() *paymentsv1.Outcome {
			p := f.payments[in.GetPaymentId()]
			if p == nil {
				return payRefusal("not_found")
			}
			p.released += p.authorized - p.captured - p.released
			return f.paymentOutcome(in.GetPaymentId())
		},
		payRefusal)
	if err != nil {
		return nil, err
	}
	return &paymentsv1.VoidResponse{Outcome: out}, nil
}

// GetPayment reads one payment. It is not on the saga path. A missing payment
// is a gRPC NotFound.
func (f *fakePayments) GetPayment(_ context.Context, in *paymentsv1.GetPaymentRequest, _ ...grpc.CallOption) (*paymentsv1.GetPaymentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := f.payments[in.GetPaymentId()]
	if p == nil {
		return nil, status.Error(codes.NotFound, "fake: payment not found")
	}
	return &paymentsv1.GetPaymentResponse{Payment: f.paymentOutcome(in.GetPaymentId()).GetPayment()}, nil
}

// fakeClaim is the domain state of one claim at the fake.
type fakeClaim struct {
	status      claimsv1.ClaimStatus
	patientPay  int64
	ingredient  int64
	planPaid    int64
	memberID    string
	serviceDate string
}

// fakeClaims implements claimsv1.ClaimsServiceClient. Its Bill pays patientPay
// on the copay (set by a test with setCopay) and records a claim row for the
// refusals that create one, the same as internal/claims.
type fakeClaims struct {
	keyedReplies

	// log is the shared call log.
	log *callLog

	// claims is the domain state, guarded by keyedReplies.mu.
	claims map[string]*fakeClaim

	// copay is the patient share that an ok Bill computes, in minor units.
	copay int64
}

// newFakeClaims returns a fake claims service whose ok bills charge 1000.
func newFakeClaims(log *callLog) *fakeClaims {
	return &fakeClaims{keyedReplies: keyedReplies{replies: map[string]recorded{}, queues: map[string][]scripted{}}, log: log, claims: map[string]*fakeClaim{}, copay: 1000}
}

// setCopay sets the patient share of the next ok bills.
func (f *fakeClaims) setCopay(v int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.copay = v
}

// claimRefusal builds a refused claims Outcome with no claim row.
func claimRefusal(reason string) *claimsv1.Outcome {
	return &claimsv1.Outcome{Rejected: true, Reason: reason}
}

// claimOutcome builds the Outcome for claim id from the domain state. The
// caller holds the lock.
func (f *fakeClaims) claimOutcome(id string) *claimsv1.Outcome {
	c := f.claims[id]
	return &claimsv1.Outcome{Claim: &claimsv1.Claim{
		Id:                  id,
		MemberId:            c.memberID,
		ServiceDate:         c.serviceDate,
		IngredientCostMinor: c.ingredient,
		Status:              c.status,
		PatientPayMinor:     c.patientPay,
		PlanPaidMinor:       c.planPaid,
	}}
}

// CheckEligibility is the E1 check. It is not on the saga path, so it always
// answers covered.
func (f *fakeClaims) CheckEligibility(_ context.Context, _ *claimsv1.CheckEligibilityRequest, _ ...grpc.CallOption) (*claimsv1.CheckEligibilityResponse, error) {
	return &claimsv1.CheckEligibilityResponse{Covered: true, PlanId: "plan-1", CopayMinor: 1000}, nil
}

// Bill (B1) adjudicates one fill. The ok reply is a paid claim with patient_pay
// set to the copay of the fake. The refusal reply is a rejected claim row, except
// for member_not_found, which writes no row (the same as internal/claims).
func (f *fakeClaims) Bill(ctx context.Context, in *claimsv1.BillRequest, _ ...grpc.CallOption) (*claimsv1.BillResponse, error) {
	f.log.add("Bill", in.GetIdempotencyKey())
	out, err := runKeyed(ctx, &f.keyedReplies, "Bill", in.GetIdempotencyKey(),
		func() *claimsv1.Outcome {
			id := newFakeID()
			pay := f.copay
			f.claims[id] = &fakeClaim{
				status:      claimsv1.ClaimStatus_CLAIM_STATUS_PAID,
				patientPay:  pay,
				planPaid:    in.GetIngredientCostMinor() - pay,
				ingredient:  in.GetIngredientCostMinor(),
				memberID:    in.GetMemberId(),
				serviceDate: in.GetServiceDate(),
			}
			return f.claimOutcome(id)
		},
		func(reason string) *claimsv1.Outcome {
			if reason == "member_not_found" {
				return claimRefusal(reason)
			}
			id := newFakeID()
			f.claims[id] = &fakeClaim{
				status:      claimsv1.ClaimStatus_CLAIM_STATUS_REJECTED,
				ingredient:  in.GetIngredientCostMinor(),
				memberID:    in.GetMemberId(),
				serviceDate: in.GetServiceDate(),
			}
			out := f.claimOutcome(id)
			out.Rejected = true
			out.Reason = reason
			return out
		})
	if err != nil {
		return nil, err
	}
	return &claimsv1.BillResponse{Outcome: out}, nil
}

// Reverse (B2) cancels a paid claim. A claim that is not paid is refused with
// wrong_status, and an unknown claim with not_found.
func (f *fakeClaims) Reverse(ctx context.Context, in *claimsv1.ReverseRequest, _ ...grpc.CallOption) (*claimsv1.ReverseResponse, error) {
	f.log.add("Reverse", in.GetIdempotencyKey())
	out, err := runKeyed(ctx, &f.keyedReplies, "Reverse", in.GetIdempotencyKey(),
		func() *claimsv1.Outcome {
			c := f.claims[in.GetClaimId()]
			if c == nil {
				return claimRefusal("not_found")
			}
			if c.status != claimsv1.ClaimStatus_CLAIM_STATUS_PAID {
				return claimRefusal("wrong_status")
			}
			c.status = claimsv1.ClaimStatus_CLAIM_STATUS_REVERSED
			c.patientPay = 0
			c.planPaid = 0
			return f.claimOutcome(in.GetClaimId())
		},
		claimRefusal)
	if err != nil {
		return nil, err
	}
	return &claimsv1.ReverseResponse{Outcome: out}, nil
}

// GetClaim reads one claim. It is not on the saga path. A missing claim is a
// gRPC NotFound.
func (f *fakeClaims) GetClaim(_ context.Context, in *claimsv1.GetClaimRequest, _ ...grpc.CallOption) (*claimsv1.GetClaimResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claims[in.GetClaimId()] == nil {
		return nil, status.Error(codes.NotFound, "fake: claim not found")
	}
	return &claimsv1.GetClaimResponse{Claim: f.claimOutcome(in.GetClaimId()).GetClaim()}, nil
}
