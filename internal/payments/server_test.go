package payments

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
	"github.com/wonbyte/signa/internal/testdb"
)

// These are gRPC integration tests. They run the real Server on an in-memory
// bufconn listener, dial it with a real client, and use real Postgres through
// testdb.Pool. They skip unless SIGNA_TEST_PAYMENTS_DSN is set.
//
// They check the mapping rules in server.go: request shape errors are
// InvalidArgument, business refusals are a normal Outcome with rejected = true,
// unknown payments are NotFound, and the rest is Internal (no SQL text leaks).

// compile-time check: *Server must implement the generated server interface.
// If a method is missing or has the wrong signature, the test package fails
// to compile, so the mistake shows up before any test runs.
var _ paymentsv1.PaymentsServiceServer = (*Server)(nil)

// srvPool returns a migrated test pool with every table the gRPC tests touch
// emptied. outbox and inbox are listed too, so a later test in this package
// cannot see rows left behind by an outbox test.
func srvPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	return testdb.Pool(t, "payments", "ledger_entries", "payments", "idempotency_keys", "outbox", "inbox")
}

// newTestConn starts a Server on a bufconn listener and returns a client
// connection to it. The server has the payments service and the health service
// registered, the same two as the binary. Both are stopped when the test ends.
//
// bufconn is an in-memory listener, so the test exercises the real gRPC stack
// (framing, codes, status) without opening a TCP port.
func newTestConn(t *testing.T, pool *pgxpool.Pool) *grpc.ClientConn {
	t.Helper()

	// 1 MiB buffer is enough for the small messages in these tests.
	lis := bufconn.Listen(1 << 20)

	gs := grpc.NewServer()
	paymentsv1.RegisterPaymentsServiceServer(gs, NewServer(NewService(pool, time.Hour), pool))

	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(paymentsv1.PaymentsService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)

	// Serve returns when the server stops. Its error is not checked, because
	// Stop makes it return a non-nil error that is expected here.
	go func() { _ = gs.Serve(lis) }()
	// Cleanups run last-in first-out, so Stop runs after the connection closes.
	t.Cleanup(gs.Stop)

	// "passthrough:///bufnet" is a placeholder target. The custom dialer below
	// ignores the address and always connects to the bufconn listener.
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("newTestConn: grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// newTestClient returns a PaymentsService client connected to a fresh test
// server on pool. See newTestConn for the server's lifetime.
func newTestClient(t *testing.T, pool *pgxpool.Pool) paymentsv1.PaymentsServiceClient {
	t.Helper()
	return paymentsv1.NewPaymentsServiceClient(newTestConn(t, pool))
}

// rpcCtx returns a context with a short deadline. A hung RPC then fails the
// test in seconds instead of blocking the whole run.
func rpcCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// authorizeRPC calls Authorize with a fixed ttl of one hour and fails the test
// on a gRPC error. It returns the new payment's proto id.
func authorizeRPC(t *testing.T, c paymentsv1.PaymentsServiceClient, key string, amount int64) string {
	t.Helper()
	res, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{
		IdempotencyKey: key,
		AmountMinor:    amount,
		TtlSeconds:     3600,
	})
	if err != nil {
		t.Fatalf("Authorize(%q, %d): %v", key, amount, err)
	}
	return res.GetOutcome().GetPayment().GetId()
}

// wantCode asserts that err is a gRPC status error with the given code. A nil
// err fails the test, because every caller expects an error here.
func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("got nil error, want code %s", want)
	}
	if got := status.Code(err); got != want {
		t.Fatalf("status code = %s, want %s (err: %v)", got, want, err)
	}
}

// TestServerFullFlow runs the whole lifecycle over gRPC: authorize 1000, capture
// 400, refund 100, then read the payment back. It checks the amounts, the status
// enum at each step, and the timestamps. expires_at is set from the start.
// captured_at is nil until the first capture.
func TestServerFullFlow(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	// Authorize: status authorized, amounts at the start, no capture yet.
	auth, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{
		IdempotencyKey: "flow-auth",
		AmountMinor:    1000,
		TtlSeconds:     3600,
	})
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	if auth.GetOutcome().GetRejected() {
		t.Fatalf("Authorize rejected: %s", auth.GetOutcome().GetReason())
	}
	p := auth.GetOutcome().GetPayment()
	if p.GetStatus() != paymentsv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED {
		t.Fatalf("after authorize status = %s, want AUTHORIZED", p.GetStatus())
	}
	if p.GetAuthorizedMinor() != 1000 || p.GetCapturedMinor() != 0 || p.GetRefundedMinor() != 0 || p.GetReleasedMinor() != 0 {
		t.Fatalf("after authorize amounts = %v, want authorized 1000 and the rest 0", p)
	}
	if p.GetExpiresAt() == nil {
		t.Fatal("after authorize expires_at is nil, want set")
	}
	if p.GetCapturedAt() != nil {
		t.Fatalf("after authorize captured_at = %v, want nil", p.GetCapturedAt())
	}
	id := p.GetId()

	// Capture 400: status captured, captured_at now set.
	capRes, err := c.Capture(rpcCtx(t), &paymentsv1.CaptureRequest{
		IdempotencyKey: "flow-cap",
		PaymentId:      id,
		AmountMinor:    400,
	})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if capRes.GetOutcome().GetRejected() {
		t.Fatalf("Capture rejected: %s", capRes.GetOutcome().GetReason())
	}
	p = capRes.GetOutcome().GetPayment()
	if p.GetStatus() != paymentsv1.PaymentStatus_PAYMENT_STATUS_CAPTURED {
		t.Fatalf("after capture status = %s, want CAPTURED", p.GetStatus())
	}
	if p.GetCapturedMinor() != 400 {
		t.Fatalf("after capture captured = %d, want 400", p.GetCapturedMinor())
	}
	if p.GetCapturedAt() == nil {
		t.Fatal("after capture captured_at is nil, want set")
	}

	// Refund 100: status refunded, captured stays 400, refunded is 100.
	ref, err := c.Refund(rpcCtx(t), &paymentsv1.RefundRequest{
		IdempotencyKey: "flow-ref",
		PaymentId:      id,
		AmountMinor:    100,
	})
	if err != nil {
		t.Fatalf("Refund: %v", err)
	}
	if ref.GetOutcome().GetRejected() {
		t.Fatalf("Refund rejected: %s", ref.GetOutcome().GetReason())
	}
	p = ref.GetOutcome().GetPayment()
	if p.GetStatus() != paymentsv1.PaymentStatus_PAYMENT_STATUS_REFUNDED {
		t.Fatalf("after refund status = %s, want REFUNDED", p.GetStatus())
	}
	if p.GetCapturedMinor() != 400 || p.GetRefundedMinor() != 100 || p.GetAuthorizedMinor() != 1000 {
		t.Fatalf("after refund amounts authorized=%d captured=%d refunded=%d, want 1000/400/100",
			p.GetAuthorizedMinor(), p.GetCapturedMinor(), p.GetRefundedMinor())
	}

	// GetPayment: the stored state matches the refund outcome exactly.
	got, err := c.GetPayment(rpcCtx(t), &paymentsv1.GetPaymentRequest{PaymentId: id})
	if err != nil {
		t.Fatalf("GetPayment: %v", err)
	}
	if !proto.Equal(got.GetPayment(), ref.GetOutcome().GetPayment()) {
		t.Fatalf("GetPayment = %v, want the same as the refund outcome %v", got.GetPayment(), ref.GetOutcome().GetPayment())
	}
	if got.GetPayment().GetCapturedAt() == nil || got.GetPayment().GetExpiresAt() == nil {
		t.Fatal("GetPayment is missing captured_at or expires_at")
	}
}

// TestServerAuthorizeReplay sends the same Authorize twice with one key. Both
// replies must name the same payment and be equal (S1). The second call must
// not create a second payment.
func TestServerAuthorizeReplay(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	req := &paymentsv1.AuthorizeRequest{IdempotencyKey: "replay-auth", AmountMinor: 500, TtlSeconds: 3600}
	first, err := c.Authorize(rpcCtx(t), req)
	if err != nil {
		t.Fatalf("first Authorize: %v", err)
	}
	second, err := c.Authorize(rpcCtx(t), req)
	if err != nil {
		t.Fatalf("second Authorize: %v", err)
	}
	if first.GetOutcome().GetPayment().GetId() != second.GetOutcome().GetPayment().GetId() {
		t.Fatalf("replay gave a new payment: first %s, second %s",
			first.GetOutcome().GetPayment().GetId(), second.GetOutcome().GetPayment().GetId())
	}
	if !proto.Equal(first, second) {
		t.Fatalf("replay reply differs:\nfirst  %v\nsecond %v", first, second)
	}
	if n := svcPaymentCount(t, pool); n != 1 {
		t.Fatalf("payment rows = %d, want 1 after a replayed Authorize", n)
	}
}

// TestServerRejections checks the business refusals. Each one must come back
// as a normal response with rejected = true and the right reason (S4, S9b). It
// must not be a gRPC error. For a payment that exists, the Outcome carries its
// current state. For an unknown id, the payment field is nil.
func TestServerRejections(t *testing.T) {
	type rejectCase struct {
		name        string
		op          string // "capture" or "refund"
		unknownID   bool   // use a random id that was never authorized
		amount      int64
		wantReason  string
		wantPayment bool // true when the Outcome must carry the current state
		wantStatus  paymentsv1.PaymentStatus
	}
	cases := []rejectCase{
		{
			// Captured 2000 against 1000 authorized breaks S4.
			name:        "capture over authorized",
			op:          "capture",
			amount:      2000,
			wantReason:  reasonInsufficientAuthorization,
			wantPayment: true,
			wantStatus:  paymentsv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED,
		},
		{
			// Nothing is captured yet, so a refund breaks the status rule.
			name:        "refund before capture",
			op:          "refund",
			amount:      100,
			wantReason:  reasonWrongStatus,
			wantPayment: true,
			wantStatus:  paymentsv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED,
		},
		{
			// A random id that was never authorized. Nothing is locked or written.
			name:        "capture unknown payment",
			op:          "capture",
			unknownID:   true,
			amount:      100,
			wantReason:  reasonNotFound,
			wantPayment: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := srvPool(t)
			c := newTestClient(t, pool)

			// Every case starts from an authorized payment of 1000, except the
			// unknown-id case, which uses a fresh random id.
			id := authorizeRPC(t, c, "rej-auth-"+strings.ReplaceAll(tc.name, " ", "-"), 1000)
			if tc.unknownID {
				pid, err := NewPaymentID()
				if err != nil {
					t.Fatalf("NewPaymentID: %v", err)
				}
				id = pid.String()
			}

			var out *paymentsv1.Outcome
			var err error
			key := "rej-" + strings.ReplaceAll(tc.name, " ", "-")
			switch tc.op {
			case "capture":
				var res *paymentsv1.CaptureResponse
				res, err = c.Capture(rpcCtx(t), &paymentsv1.CaptureRequest{IdempotencyKey: key, PaymentId: id, AmountMinor: tc.amount})
				out = res.GetOutcome()
			case "refund":
				var res *paymentsv1.RefundResponse
				res, err = c.Refund(rpcCtx(t), &paymentsv1.RefundRequest{IdempotencyKey: key, PaymentId: id, AmountMinor: tc.amount})
				out = res.GetOutcome()
			default:
				t.Fatalf("unknown op %q", tc.op)
			}

			// A refusal is not an error. Any gRPC error here is a bug.
			if err != nil {
				t.Fatalf("%s returned a gRPC error for a business refusal: %v", tc.op, err)
			}
			if !out.GetRejected() {
				t.Fatalf("Outcome.Rejected = false, want true")
			}
			if out.GetReason() != tc.wantReason {
				t.Fatalf("Outcome.Reason = %q, want %q", out.GetReason(), tc.wantReason)
			}
			if !tc.wantPayment {
				if out.GetPayment() != nil {
					t.Fatalf("Outcome.Payment = %v, want nil for an unknown payment", out.GetPayment())
				}
				return
			}
			p := out.GetPayment()
			if p == nil {
				t.Fatal("Outcome.Payment is nil, want the current state")
			}
			if p.GetStatus() != tc.wantStatus {
				t.Fatalf("Outcome.Payment.Status = %s, want %s", p.GetStatus(), tc.wantStatus)
			}
			if p.GetAuthorizedMinor() != 1000 || p.GetCapturedMinor() != 0 {
				t.Fatalf("Outcome.Payment amounts = %v, want authorized 1000 and captured 0", p)
			}
			if p.GetExpiresAt() == nil {
				t.Fatal("Outcome.Payment.ExpiresAt is nil, want set")
			}
		})
	}
}

// TestServerInvalidArgument checks the request-shape rules. Each bad request must
// return codes.InvalidArgument before any Service call. The key-reuse case is
// different: the first request is valid, and the second reuses its key with a
// different amount, which is also InvalidArgument (ErrRequestMismatch).
func TestServerInvalidArgument(t *testing.T) {
	type argCase struct {
		name string
		// run makes the call. It may set up state first. It returns the error.
		run func(t *testing.T, c paymentsv1.PaymentsServiceClient) error
		// wantMsg, when set, must appear in the error message. It checks that
		// the client gets a useful message for the reuse case.
		wantMsg string
	}
	cases := []argCase{
		{
			name: "empty idempotency key",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "", AmountMinor: 1000, TtlSeconds: 3600})
				return err
			},
		},
		{
			name: "amount zero",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "arg-zero", AmountMinor: 0, TtlSeconds: 3600})
				return err
			},
		},
		{
			name: "amount negative",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "arg-neg", AmountMinor: -1, TtlSeconds: 3600})
				return err
			},
		},
		{
			name: "ttl zero",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "arg-ttl", AmountMinor: 1000, TtlSeconds: 0})
				return err
			},
		},
		{
			name: "ttl overflows duration",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "arg-ttl-big", AmountMinor: 1000, TtlSeconds: 1 << 62})
				return err
			},
		},
		{
			name: "capture with bad payment id",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.Capture(rpcCtx(t), &paymentsv1.CaptureRequest{IdempotencyKey: "arg-bad-id", PaymentId: "nope", AmountMinor: 100})
				return err
			},
		},
		{
			name: "refund with bad payment id",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.Refund(rpcCtx(t), &paymentsv1.RefundRequest{IdempotencyKey: "arg-bad-id-r", PaymentId: "nope", AmountMinor: 100})
				return err
			},
		},
		{
			name: "get payment with bad id",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				_, err := c.GetPayment(rpcCtx(t), &paymentsv1.GetPaymentRequest{PaymentId: "nope"})
				return err
			},
		},
		{
			// The first Authorize succeeds. The second uses the same key with a
			// different amount, so Claim sees a different request hash.
			name: "key reused for a different amount",
			run: func(t *testing.T, c paymentsv1.PaymentsServiceClient) error {
				if _, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "arg-reuse", AmountMinor: 1000, TtlSeconds: 3600}); err != nil {
					t.Fatalf("setup Authorize: %v", err)
				}
				_, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "arg-reuse", AmountMinor: 999, TtlSeconds: 3600})
				return err
			},
			wantMsg: "reused for a different request",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := srvPool(t)
			c := newTestClient(t, pool)
			err := tc.run(t, c)
			wantCode(t, err, codes.InvalidArgument)
			if tc.wantMsg != "" && !strings.Contains(status.Convert(err).Message(), tc.wantMsg) {
				t.Fatalf("message = %q, want it to contain %q", status.Convert(err).Message(), tc.wantMsg)
			}
		})
	}
}

// TestServerGetPaymentNotFound checks that an unknown but well-formed id is
// codes.NotFound. A malformed id is InvalidArgument, and that case is covered
// in TestServerInvalidArgument.
func TestServerGetPaymentNotFound(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	pid, err := NewPaymentID()
	if err != nil {
		t.Fatalf("NewPaymentID: %v", err)
	}
	_, err = c.GetPayment(rpcCtx(t), &paymentsv1.GetPaymentRequest{PaymentId: pid.String()})
	wantCode(t, err, codes.NotFound)
}

// TestServerHealth checks that the health service reports SERVING for the
// PaymentsService name and for the whole server. A load balancer reads this same
// answer through the grpc health protocol.
func TestServerHealth(t *testing.T) {
	pool := srvPool(t)
	hc := healthpb.NewHealthClient(newTestConn(t, pool))

	for _, name := range []string{"", paymentsv1.PaymentsService_ServiceDesc.ServiceName} {
		res, err := hc.Check(rpcCtx(t), &healthpb.HealthCheckRequest{Service: name})
		if err != nil {
			t.Fatalf("health Check(%q): %v", name, err)
		}
		if res.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("health Check(%q) = %s, want SERVING", name, res.GetStatus())
		}
	}
}

// TestServerInternalErrorHidesDetail closes the pool before the call, so the
// Service fails with an infrastructure error. The client must get codes.Internal
// with the generic message only. The SQL and driver text must not reach the
// client, because it could help an attacker map the database.
func TestServerInternalErrorHidesDetail(t *testing.T) {
	// srvPool is called only for its skip check (no DSN, no test) and its
	// truncation. The pool it returns is not used, because srvPool holds an
	// advisory-lock connection that makes Close block until the test ends.
	_ = srvPool(t)

	// A separate pool that is closed before any connection is taken. Begin on
	// a closed pool fails at once, so the Service returns an infrastructure
	// error with no database round trip.
	dsn := os.Getenv(fmt.Sprintf(testdb.EnvVar, "PAYMENTS"))
	closed, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	closed.Close()
	c := newTestClient(t, closed)

	_, err = c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "internal-x", AmountMinor: 1000, TtlSeconds: 3600})
	wantCode(t, err, codes.Internal)
	if msg := status.Convert(err).Message(); msg != "internal error" {
		t.Fatalf("message = %q, want the generic %q", msg, "internal error")
	}
}

// marshalDeterministic encodes m with deterministic field order, so two
// equal messages give equal bytes and a byte comparison is meaningful.
func marshalDeterministic(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		t.Fatalf("marshal %T: %v", m, err)
	}
	return b
}

// TestServerReplayAfterLaterWrite checks S1 on the wire: a retried key gets
// the FIRST reply byte for byte, even after later writes changed the
// payment. Authorize with key K, capture and refund, then retry Authorize K
// and Capture's key: each reply must equal its first reply (status
// authorized and captured 0 for the Authorize), not the current payment.
func TestServerReplayAfterLaterWrite(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	authReq := &paymentsv1.AuthorizeRequest{IdempotencyKey: "K", AmountMinor: 1000, TtlSeconds: 3600}
	first, err := c.Authorize(rpcCtx(t), authReq)
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	id := first.GetOutcome().GetPayment().GetId()

	capReq := &paymentsv1.CaptureRequest{IdempotencyKey: "K-cap", PaymentId: id, AmountMinor: 400}
	firstCap, err := c.Capture(rpcCtx(t), capReq)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if _, err := c.Refund(rpcCtx(t), &paymentsv1.RefundRequest{IdempotencyKey: "K-ref", PaymentId: id, AmountMinor: 100}); err != nil {
		t.Fatalf("Refund: %v", err)
	}

	again, err := c.Authorize(rpcCtx(t), authReq)
	if err != nil {
		t.Fatalf("retry Authorize: %v", err)
	}
	if p := again.GetOutcome().GetPayment(); p.GetStatus() != paymentsv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED || p.GetCapturedMinor() != 0 {
		t.Errorf("retried Authorize reply shows status %s captured %d, want the first reply (AUTHORIZED, 0)",
			p.GetStatus(), p.GetCapturedMinor())
	}
	if !bytes.Equal(marshalDeterministic(t, first), marshalDeterministic(t, again)) {
		t.Errorf("retried Authorize reply differs from the first:\nfirst %v\nretry %v", first, again)
	}

	capAgain, err := c.Capture(rpcCtx(t), capReq)
	if err != nil {
		t.Fatalf("retry Capture: %v", err)
	}
	if !bytes.Equal(marshalDeterministic(t, firstCap), marshalDeterministic(t, capAgain)) {
		t.Errorf("retried Capture reply differs from the first:\nfirst %v\nretry %v", firstCap, capAgain)
	}
}

// TestServerReservedKey checks that a key in the system txn namespace
// ("expire:...") is refused as InvalidArgument and claims nothing, so it can
// never collide with the sweeper's ledger txn id.
func TestServerReservedKey(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)
	id := authorizeRPC(t, c, "ok-key", 1000)

	_, err := c.Authorize(rpcCtx(t), &paymentsv1.AuthorizeRequest{IdempotencyKey: "expire:" + id, AmountMinor: 1, TtlSeconds: 60})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.Void(rpcCtx(t), &paymentsv1.VoidRequest{IdempotencyKey: "expire:" + id, PaymentId: id})
	wantCode(t, err, codes.InvalidArgument)
	if n := svcKeyRows(t, pool, "expire:"+id); n != 0 {
		t.Errorf("idempotency rows for reserved key = %d, want 0", n)
	}
}
