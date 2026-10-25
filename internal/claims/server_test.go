package claims

import (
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

	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
	"github.com/wonbyte/signa/internal/testdb"
)

// These are gRPC integration tests. They run the real Server on an in-memory
// bufconn listener, dial it with a real client, and use real Postgres through
// testdb.Pool. They skip unless SIGNA_TEST_CLAIMS_DSN is set.
//
// They check the mapping rules in server.go: request shape errors are
// InvalidArgument, business refusals are a normal Outcome with rejected = true,
// unknown claims are NotFound on GetClaim, and the rest is Internal (no SQL text
// leaks). The rule IDs C1 to C4 are checked end to end through the wire.

// compile-time check: *Server must implement the generated server interface.
// If a method is missing or has the wrong signature, the test package fails
// to compile, so the mistake shows up before any test runs.
var _ claimsv1.ClaimsServiceServer = (*Server)(nil)

// Fixed test data. m1 is an active member on plan-a, copay 1000 minor units,
// covered from 2020-01-01 with no end date. ndcA is the NDC used by most tests.
const (
	testMember   = "m1"
	testNDC      = "00002-3228-30"
	testDate     = "2024-05-01"
	testCost     = int64(2500)
	testCopay    = int64(1000)
	testPlanPaid = testCost - testCopay
)

// srvPool returns a migrated test pool with every table the gRPC tests touch
// emptied, then seeds the one member the tests bill against. outbox and inbox
// are listed too, so a later test in this package cannot see rows left behind
// by an outbox test.
func srvPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := testdb.Pool(t, "claims", "claims", "members", "idempotency_keys", "outbox", "inbox")

	// The member is inserted with raw SQL on purpose: the tests should not depend
	// on any Go helper for seed data. The values are the same as the literal row
	// ('m1','plan-a',true,1000,'2020-01-01',NULL).
	_, err := pool.Exec(context.Background(),
		`INSERT INTO members (member_id, plan_id, active, copay_minor, coverage_start, coverage_end)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		testMember, "plan-a", true, testCopay, "2020-01-01", nil)
	if err != nil {
		t.Fatalf("seed member: %v", err)
	}
	return pool
}

// newTestConn starts a Server on a bufconn listener and returns a client
// connection to it. The server has the claims service and the health service
// registered, the same two as the binary. Both are stopped when the test ends.
//
// bufconn is an in-memory listener, so the test exercises the real gRPC stack
// (framing, codes, status) without opening a TCP port.
func newTestConn(t *testing.T, pool *pgxpool.Pool) *grpc.ClientConn {
	t.Helper()

	// 1 MiB buffer is enough for the small messages in these tests.
	lis := bufconn.Listen(1 << 20)

	gs := grpc.NewServer()
	claimsv1.RegisterClaimsServiceServer(gs, NewServer(NewService(pool, time.Hour), pool))

	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(claimsv1.ClaimsService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)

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

// newTestClient returns a ClaimsService client connected to a fresh test server
// on pool. See newTestConn for the server's lifetime.
func newTestClient(t *testing.T, pool *pgxpool.Pool) claimsv1.ClaimsServiceClient {
	t.Helper()
	return claimsv1.NewClaimsServiceClient(newTestConn(t, pool))
}

// rpcCtx returns a context with a short deadline. A hung RPC then fails the
// test in seconds instead of blocking the whole run.
func rpcCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// billRPC sends a Bill for the standard test fill (member m1, testNDC, testDate,
// testCost) under key and fails the test on a gRPC error. It returns the outcome
// so the caller can check rejection and the claim.
func billRPC(t *testing.T, c claimsv1.ClaimsServiceClient, key string) *claimsv1.Outcome {
	t.Helper()
	res, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{
		IdempotencyKey:      key,
		MemberId:            testMember,
		Ndc:                 testNDC,
		Quantity:            30,
		ServiceDate:         testDate,
		IngredientCostMinor: testCost,
	})
	if err != nil {
		t.Fatalf("Bill(%q): %v", key, err)
	}
	return res.GetOutcome()
}

// reverseRPC sends a Reverse for claimID under key and fails the test on a gRPC
// error. It returns the outcome.
func reverseRPC(t *testing.T, c claimsv1.ClaimsServiceClient, key, claimID string) *claimsv1.Outcome {
	t.Helper()
	res, err := c.Reverse(rpcCtx(t), &claimsv1.ReverseRequest{IdempotencyKey: key, ClaimId: claimID})
	if err != nil {
		t.Fatalf("Reverse(%q, %s): %v", key, claimID, err)
	}
	return res.GetOutcome()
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

// wantRejected asserts that an outcome is a business refusal with the given
// reason. A refusal is data, so it must come back with a nil gRPC error (the
// caller checks that before calling this).
func wantRejected(t *testing.T, out *claimsv1.Outcome, reason string) {
	t.Helper()
	if !out.GetRejected() {
		t.Fatalf("outcome not rejected, want rejected with reason %q", reason)
	}
	if out.GetReason() != reason {
		t.Fatalf("reason = %q, want %q", out.GetReason(), reason)
	}
}

// TestServerCheckEligibility covers E1 over gRPC. A covered member reports the
// plan and copay in minor units. An unknown member is a normal answer with
// covered = false and reason member_not_found, not a gRPC error (the wire
// contract in claims.proto).
func TestServerCheckEligibility(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	// Covered: m1 is active and the date is inside its coverage window.
	el, err := c.CheckEligibility(rpcCtx(t), &claimsv1.CheckEligibilityRequest{MemberId: testMember, ServiceDate: testDate})
	if err != nil {
		t.Fatalf("CheckEligibility(m1): %v", err)
	}
	if !el.GetCovered() {
		t.Fatalf("covered = false, reason %q; want covered", el.GetReason())
	}
	if el.GetPlanId() != "plan-a" || el.GetCopayMinor() != testCopay {
		t.Fatalf("plan = %q copay = %d, want plan-a and %d", el.GetPlanId(), el.GetCopayMinor(), testCopay)
	}

	// Not covered: an unknown member is refused as data, not as an error.
	el, err = c.CheckEligibility(rpcCtx(t), &claimsv1.CheckEligibilityRequest{MemberId: "nobody", ServiceDate: testDate})
	if err != nil {
		t.Fatalf("CheckEligibility(nobody): %v", err)
	}
	if el.GetCovered() || el.GetReason() != "member_not_found" {
		t.Fatalf("covered = %v reason = %q, want false and member_not_found", el.GetCovered(), el.GetReason())
	}
}

// TestServerBillHappy bills a 2500 fill for m1 with copay 1000. The split must
// be patient 1000 and plan 1500 (rule C1: they add up to the cost). The status
// is PAID and the service date comes back as the same YYYY-MM-DD string. A
// GetClaim by the returned id reads the same claim back.
func TestServerBillHappy(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	out := billRPC(t, c, "bill-happy")
	if out.GetRejected() {
		t.Fatalf("Bill rejected: %s", out.GetReason())
	}
	got := out.GetClaim()
	if got.GetId() == "" {
		t.Fatal("Bill returned no claim id")
	}
	if got.GetStatus() != claimsv1.ClaimStatus_CLAIM_STATUS_PAID {
		t.Fatalf("status = %s, want PAID", got.GetStatus())
	}
	if got.GetPatientPayMinor() != testCopay || got.GetPlanPaidMinor() != testPlanPaid {
		t.Fatalf("split = patient %d plan %d, want %d and %d",
			got.GetPatientPayMinor(), got.GetPlanPaidMinor(), testCopay, testPlanPaid)
	}
	if got.GetServiceDate() != testDate {
		t.Fatalf("service_date = %q, want %q", got.GetServiceDate(), testDate)
	}
	if got.GetSubmittedAt() == nil {
		t.Fatal("submitted_at is nil, want a timestamp")
	}
	if got.GetReversedAt() != nil {
		t.Fatal("reversed_at is set on a paid claim")
	}

	// GetClaim reads the stored row, not the response, so it must match.
	read, err := c.GetClaim(rpcCtx(t), &claimsv1.GetClaimRequest{ClaimId: got.GetId()})
	if err != nil {
		t.Fatalf("GetClaim: %v", err)
	}
	if read.GetClaim().GetId() != got.GetId() ||
		read.GetClaim().GetStatus() != claimsv1.ClaimStatus_CLAIM_STATUS_PAID ||
		read.GetClaim().GetPatientPayMinor() != testCopay ||
		read.GetClaim().GetPlanPaidMinor() != testPlanPaid ||
		read.GetClaim().GetServiceDate() != testDate {
		t.Fatalf("GetClaim = %v, does not match the Bill response %v", read.GetClaim(), got)
	}
}

// TestServerBillReplay sends the same Bill twice with the same key. The second
// call must return the same claim id, so a retry does not bill twice (S1).
func TestServerBillReplay(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	first := billRPC(t, c, "bill-replay")
	second := billRPC(t, c, "bill-replay")
	if first.GetClaim().GetId() == "" {
		t.Fatal("first Bill returned no claim id")
	}
	if second.GetClaim().GetId() != first.GetClaim().GetId() {
		t.Fatalf("replay id = %s, want %s", second.GetClaim().GetId(), first.GetClaim().GetId())
	}
}

// TestServerDuplicateFill bills the same fill under a new key after a paid
// claim exists. The Service refuses it with duplicate_fill (rule C4), and the
// refusal is a normal Outcome, not an error.
func TestServerDuplicateFill(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	if out := billRPC(t, c, "dup-first"); out.GetRejected() {
		t.Fatalf("setup Bill rejected: %s", out.GetReason())
	}
	wantRejected(t, billRPC(t, c, "dup-second"), "duplicate_fill")
}

// TestServerReverse reverses a paid claim. The status becomes REVERSED, the
// amounts are zeroed (rule C3: a reversed claim owes nothing), and reversed_at
// is set.
func TestServerReverse(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	paid := billRPC(t, c, "rev-bill").GetClaim()
	out := reverseRPC(t, c, "rev-reverse", paid.GetId())
	if out.GetRejected() {
		t.Fatalf("Reverse rejected: %s", out.GetReason())
	}
	got := out.GetClaim()
	if got.GetStatus() != claimsv1.ClaimStatus_CLAIM_STATUS_REVERSED {
		t.Fatalf("status = %s, want REVERSED", got.GetStatus())
	}
	if got.GetPatientPayMinor() != 0 || got.GetPlanPaidMinor() != 0 {
		t.Fatalf("amounts after reverse = patient %d plan %d, want 0 and 0",
			got.GetPatientPayMinor(), got.GetPlanPaidMinor())
	}
	if got.GetReversedAt() == nil {
		t.Fatal("reversed_at is nil after Reverse, want a timestamp")
	}
}

// TestServerReverseTwice reverses a claim, then reverses it again under a new
// key. The second Reverse is refused with wrong_status: a reversed claim cannot
// be reversed again.
func TestServerReverseTwice(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	paid := billRPC(t, c, "rev2-bill").GetClaim()
	if out := reverseRPC(t, c, "rev2-first", paid.GetId()); out.GetRejected() {
		t.Fatalf("setup Reverse rejected: %s", out.GetReason())
	}
	wantRejected(t, reverseRPC(t, c, "rev2-second", paid.GetId()), "wrong_status")
}

// TestServerReverseUnknown reverses a claim id that does not exist. The refusal
// is not_found, returned as a normal Outcome, not as a gRPC NotFound. Only
// GetClaim uses the NotFound code.
func TestServerReverseUnknown(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	id, err := NewClaimID()
	if err != nil {
		t.Fatalf("NewClaimID: %v", err)
	}
	wantRejected(t, reverseRPC(t, c, "rev-unknown", id.String()), "not_found")
}

// TestServerBillInvalidArgument is the table-driven check of the request shape
// rules. Each case must fail with InvalidArgument before any Service call, so no
// idempotency key is claimed. The table covers Bill, Reverse, CheckEligibility
// and GetClaim.
func TestServerBillInvalidArgument(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, c claimsv1.ClaimsServiceClient) error
	}{
		{
			name: "bill with empty key",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{MemberId: testMember, Ndc: testNDC, Quantity: 1, ServiceDate: testDate, IngredientCostMinor: testCost})
				return err
			},
		},
		{
			name: "bill with bad date",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "arg-date", MemberId: testMember, Ndc: testNDC, Quantity: 1, ServiceDate: "2024-13-45", IngredientCostMinor: testCost})
				return err
			},
		},
		{
			name: "bill with quantity zero",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "arg-qty", MemberId: testMember, Ndc: testNDC, Quantity: 0, ServiceDate: testDate, IngredientCostMinor: testCost})
				return err
			},
		},
		{
			name: "bill with cost zero",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "arg-cost", MemberId: testMember, Ndc: testNDC, Quantity: 1, ServiceDate: testDate, IngredientCostMinor: 0})
				return err
			},
		},
		{
			name: "bill with empty member",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "arg-member", Ndc: testNDC, Quantity: 1, ServiceDate: testDate, IngredientCostMinor: testCost})
				return err
			},
		},
		{
			name: "bill with empty ndc",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "arg-ndc", MemberId: testMember, Quantity: 1, ServiceDate: testDate, IngredientCostMinor: testCost})
				return err
			},
		},
		{
			name: "reverse with empty key",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Reverse(rpcCtx(t), &claimsv1.ReverseRequest{ClaimId: "00000000-0000-0000-0000-000000000000"})
				return err
			},
		},
		{
			name: "reverse with bad claim id",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.Reverse(rpcCtx(t), &claimsv1.ReverseRequest{IdempotencyKey: "arg-bad-id", ClaimId: "nope"})
				return err
			},
		},
		{
			name: "check eligibility with bad date",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.CheckEligibility(rpcCtx(t), &claimsv1.CheckEligibilityRequest{MemberId: testMember, ServiceDate: "05/01/2024"})
				return err
			},
		},
		{
			name: "get claim with bad claim id",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				_, err := c.GetClaim(rpcCtx(t), &claimsv1.GetClaimRequest{ClaimId: "nope"})
				return err
			},
		},
		{
			// The first Bill succeeds. The second uses the same key with a
			// different quantity, so the request hash differs.
			name: "key reused for a different request",
			run: func(t *testing.T, c claimsv1.ClaimsServiceClient) error {
				if _, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "arg-reuse", MemberId: testMember, Ndc: testNDC, Quantity: 30, ServiceDate: testDate, IngredientCostMinor: testCost}); err != nil {
					t.Fatalf("setup Bill: %v", err)
				}
				_, err := c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "arg-reuse", MemberId: testMember, Ndc: testNDC, Quantity: 31, ServiceDate: testDate, IngredientCostMinor: testCost})
				return err
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := srvPool(t)
			c := newTestClient(t, pool)
			err := tc.run(t, c)
			wantCode(t, err, codes.InvalidArgument)
		})
	}
}

// TestServerGetClaimNotFound checks that an unknown but well-formed claim id is
// codes.NotFound. A malformed id is InvalidArgument, and that case is covered in
// TestServerBillInvalidArgument.
func TestServerGetClaimNotFound(t *testing.T) {
	pool := srvPool(t)
	c := newTestClient(t, pool)

	id, err := NewClaimID()
	if err != nil {
		t.Fatalf("NewClaimID: %v", err)
	}
	_, err = c.GetClaim(rpcCtx(t), &claimsv1.GetClaimRequest{ClaimId: id.String()})
	wantCode(t, err, codes.NotFound)
}

// TestServerHealth checks that the health service reports SERVING for the
// ClaimsService name and for the whole server. A load balancer reads this same
// answer through the grpc health protocol.
func TestServerHealth(t *testing.T) {
	pool := srvPool(t)
	hc := healthpb.NewHealthClient(newTestConn(t, pool))

	for _, name := range []string{"", claimsv1.ClaimsService_ServiceDesc.ServiceName} {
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

	// A separate pool that is closed before any connection is taken. Begin on a
	// closed pool fails at once, so the Service returns an infrastructure error
	// with no database round trip.
	dsn := os.Getenv(fmt.Sprintf(testdb.EnvVar, "CLAIMS"))
	closed, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	closed.Close()
	c := newTestClient(t, closed)

	_, err = c.Bill(rpcCtx(t), &claimsv1.BillRequest{IdempotencyKey: "internal-x", MemberId: testMember, Ndc: testNDC, Quantity: 1, ServiceDate: testDate, IngredientCostMinor: testCost})
	wantCode(t, err, codes.Internal)
	if msg := status.Convert(err).Message(); msg != "internal error" {
		t.Fatalf("message = %q, want the generic %q", msg, "internal error")
	}
	if strings.Contains(status.Convert(err).Message(), "pool") {
		t.Fatalf("message leaks driver text: %q", status.Convert(err).Message())
	}
}
