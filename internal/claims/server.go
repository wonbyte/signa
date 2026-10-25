package claims

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wonbyte/signa/internal/idempotency"
	claimsv1 "github.com/wonbyte/signa/internal/pb/claims/v1"
)

// This file is the gRPC edge of the claims service. It adapts the typed
// Service operations to the generated ClaimsServiceServer interface and
// decides which failures are the client's fault and which are ours. It follows
// the same mapping as internal/payments/server.go.
//
// The mapping follows the contract in proto/claims/v1/claims.proto:
//
//   - A request whose shape is wrong (empty key, empty member or ndc, quantity
//     or cost not positive, a service_date that is not YYYY-MM-DD, a claim id
//     that does not parse) is codes.InvalidArgument. It is refused before any
//     Service call, so no idempotency key is claimed.
//   - A business refusal (not covered, duplicate fill, wrong status, unknown
//     claim on reverse) is NOT a gRPC error. It is a normal response with
//     rejected = true and a reason. The checkout saga branches on that field,
//     so a refusal must reach it as data.
//   - A key reused for a different request (idempotency.ErrRequestMismatch) is
//     codes.InvalidArgument: the client sent a bad request, not a retry.
//   - An unknown claim on GetClaim is codes.NotFound, because GetClaim is a plain
//     read with no outcome to carry a rejection.
//   - Anything else is codes.Internal with a generic message. The real error is
//     logged on the server, and SQL text never reaches the client.
//
// The rule IDs below refer to spec/README.md. C1 and C3 are enforced by the
// database (claims_split_chk, claims_unpaid_zero_chk), so the wire contract only
// has to report what the Service decided. C4 is the duplicate-fill refusal that
// the Service returns as duplicate_fill, not as an error.

// serviceDateLayout is Go's reference layout for YYYY-MM-DD. It is the only
// date form that crosses the wire for service_date. time.Parse with this layout
// returns a time at 00:00 UTC, which matches the DATE column.
const serviceDateLayout = "2006-01-02"

// Server adapts Service to the generated ClaimsServiceServer interface. It
// holds the Service for the write operations and the pool for the one read
// (GetClaim).
//
// The embedded UnimplementedClaimsServiceServer is required by the generated
// code (forward compatibility). It is embedded by value, as the generator
// expects, so a missing method fails at build time, not at run time.
type Server struct {
	// Embedding this type keeps the server compiling when the proto gains a
	// new RPC before this code has a method for it.
	claimsv1.UnimplementedClaimsServiceServer

	// svc runs CheckEligibility, Bill and Reverse.
	svc *Service
	// pool is used by GetClaim. It is passed to GetClaim as the DBTX.
	pool *pgxpool.Pool
}

// NewServer returns a Server that runs eligibility and writes on svc and reads
// on pool. The caller owns both and closes the pool after the gRPC server has
// stopped.
func NewServer(svc *Service, pool *pgxpool.Pool) *Server {
	return &Server{svc: svc, pool: pool}
}

// CheckEligibility (E1) says whether a member is covered on service_date and
// what the copay is. It is read-only and takes no idempotency key. An unknown
// member is a normal answer with covered = false and reason member_not_found,
// not a gRPC error.
func (s *Server) CheckEligibility(ctx context.Context, req *claimsv1.CheckEligibilityRequest) (*claimsv1.CheckEligibilityResponse, error) {
	memberID, date, err := parseEligibilityRequest(req)
	if err != nil {
		return nil, err
	}

	el, err := s.svc.CheckEligibility(ctx, memberID, date)
	if err != nil {
		return nil, serviceError(ctx, "check_eligibility", err)
	}
	// Eligibility maps one to one onto the response fields. The copay goes out
	// as copay_minor, an integer in minor units (no floats).
	return &claimsv1.CheckEligibilityResponse{
		Covered:    el.Covered,
		Reason:     el.Reason,
		PlanId:     el.PlanID,
		CopayMinor: el.Copay,
	}, nil
}

// Bill (B1) submits a fill for payment and returns the adjudicated split. The
// idempotency key makes a retry safe (S1): a retry with the same key returns the
// same claim id and does not bill twice. A refused fill (for example
// duplicate_fill, rule C4, or member_not_found, rule C2) is a normal Outcome
// with rejected = true.
func (s *Server) Bill(ctx context.Context, req *claimsv1.BillRequest) (*claimsv1.BillResponse, error) {
	key, br, err := parseBillRequest(req)
	if err != nil {
		return nil, err
	}

	res, err := s.svc.Bill(ctx, key, br)
	if err != nil {
		return nil, serviceError(ctx, "bill", err)
	}
	return &claimsv1.BillResponse{Outcome: resultToProto(res)}, nil
}

// Reverse (B2) cancels a paid claim. It is a write under an idempotency key
// (S1). Reversing a claim that is not paid is a refusal (wrong_status), and an
// unknown claim is a refusal (not_found). Both come back as rejected = true.
func (s *Server) Reverse(ctx context.Context, req *claimsv1.ReverseRequest) (*claimsv1.ReverseResponse, error) {
	key, id, err := parseReverseRequest(req)
	if err != nil {
		return nil, err
	}

	res, err := s.svc.Reverse(ctx, key, id)
	if err != nil {
		return nil, serviceError(ctx, "reverse", err)
	}
	return &claimsv1.ReverseResponse{Outcome: resultToProto(res)}, nil
}

// GetClaim reads one claim by id. An unknown id is codes.NotFound. This is a
// plain read with no idempotency key and no transaction.
func (s *Server) GetClaim(ctx context.Context, req *claimsv1.GetClaimRequest) (*claimsv1.GetClaimResponse, error) {
	id, err := parseClaimIDField(req.GetClaimId())
	if err != nil {
		return nil, err
	}

	c, err := GetClaim(ctx, s.pool, id)
	if err != nil {
		if errors.Is(err, ErrClaimNotFound) {
			return nil, status.Error(codes.NotFound, "claim not found")
		}
		return nil, internalError(ctx, "get_claim", err)
	}
	return &claimsv1.GetClaimResponse{Claim: toProto(c)}, nil
}

// parseEligibilityRequest checks a CheckEligibilityRequest and returns the
// member id and the service date as Go values. Every failure is InvalidArgument.
// The member id must not be empty, because an empty id can never be covered.
func parseEligibilityRequest(req *claimsv1.CheckEligibilityRequest) (string, time.Time, error) {
	memberID := req.GetMemberId()
	if memberID == "" {
		return "", time.Time{}, status.Error(codes.InvalidArgument, "member_id is required")
	}
	date, err := parseServiceDate(req.GetServiceDate())
	if err != nil {
		return "", time.Time{}, err
	}
	return memberID, date, nil
}

// parseBillRequest checks a BillRequest and returns the key and the BillRequest
// the Service takes. Every check runs before any Service call, so a malformed
// request claims no key (S1). The checks mirror the schema: quantity and cost
// must be positive (claims.quantity, claims.ingredient_cost_minor CHECKs).
func parseBillRequest(req *claimsv1.BillRequest) (string, BillRequest, error) {
	if err := checkKey(req.GetIdempotencyKey()); err != nil {
		return "", BillRequest{}, err
	}
	if req.GetMemberId() == "" {
		return "", BillRequest{}, status.Error(codes.InvalidArgument, "member_id is required")
	}
	if req.GetNdc() == "" {
		return "", BillRequest{}, status.Error(codes.InvalidArgument, "ndc is required")
	}
	if req.GetQuantity() <= 0 {
		return "", BillRequest{}, status.Error(codes.InvalidArgument, "quantity must be positive")
	}
	if req.GetIngredientCostMinor() <= 0 {
		return "", BillRequest{}, status.Error(codes.InvalidArgument, "ingredient_cost_minor must be positive")
	}
	date, err := parseServiceDate(req.GetServiceDate())
	if err != nil {
		return "", BillRequest{}, err
	}
	return req.GetIdempotencyKey(), BillRequest{
		MemberID:       req.GetMemberId(),
		NDC:            req.GetNdc(),
		Quantity:       req.GetQuantity(),
		ServiceDate:    date,
		IngredientCost: req.GetIngredientCostMinor(),
	}, nil
}

// parseReverseRequest checks a ReverseRequest and parses its claim id. It
// returns the key and the id. Every failure is InvalidArgument.
func parseReverseRequest(req *claimsv1.ReverseRequest) (string, ClaimID, error) {
	if err := checkKey(req.GetIdempotencyKey()); err != nil {
		return "", ClaimID{}, err
	}
	id, err := parseClaimIDField(req.GetClaimId())
	if err != nil {
		return "", ClaimID{}, err
	}
	return req.GetIdempotencyKey(), id, nil
}

// checkKey rejects an empty idempotency key. The key is what makes a retry safe
// (S1), so a write without one could run twice. The check is shared by Bill and
// Reverse.
func checkKey(key string) error {
	if key == "" {
		return status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	return nil
}

// parseServiceDate parses a service_date in YYYY-MM-DD form. time.Parse rejects
// impossible dates such as 2024-13-45, so the same check guards both eligibility
// and billing. The result is at 00:00 UTC. The parse error is not sent to the
// client; the message here says the same thing in the terms the client needs.
func parseServiceDate(raw string) (time.Time, error) {
	t, err := time.Parse(serviceDateLayout, raw)
	if err != nil {
		return time.Time{}, status.Error(codes.InvalidArgument, "service_date must be YYYY-MM-DD")
	}
	return t, nil
}

// parseClaimIDField parses the text claim id from a request. It accepts only
// the canonical 36-character UUID form. The parse error is not sent to the
// client; the message says the same thing in the client's terms.
func parseClaimIDField(raw string) (ClaimID, error) {
	id, err := ParseClaimID(raw)
	if err != nil {
		return ClaimID{}, status.Error(codes.InvalidArgument, "claim_id must be a canonical UUID")
	}
	return id, nil
}

// serviceError maps an error returned by a Service write or by CheckEligibility
// to a gRPC status. The client errors are InvalidArgument; everything else is
// Internal. Business refusals never reach this function, because they come back
// as a Result with Rejected set.
func serviceError(ctx context.Context, op string, err error) error {
	// ErrInvalidRequest can only come back here if the gRPC checks missed a
	// case. It is still a client error. The client sees the sentinel text, not
	// the wrapped error, so no internal detail leaks.
	if errors.Is(err, ErrInvalidRequest) {
		return status.Error(codes.InvalidArgument, ErrInvalidRequest.Error())
	}
	// errors.Is looks through the %w wrapping that the Service adds. A reused
	// key is the client's bug: the same key must carry the same request, so the
	// reply says so, and the client can pick a new key.
	if errors.Is(err, idempotency.ErrRequestMismatch) {
		return status.Error(codes.InvalidArgument, "idempotency_key was reused for a different request")
	}
	return internalError(ctx, op, err)
}

// internalError logs the real error on the server and returns a generic
// codes.Internal to the client. The real error may hold SQL text, table names
// or driver details. None of that goes to the client, so the response has no
// information an attacker could use.
func internalError(ctx context.Context, op string, err error) error {
	slog.ErrorContext(ctx, "claims grpc: operation failed", "op", op, "error", err)
	return status.Error(codes.Internal, "internal error")
}

// resultToProto converts a write Result to the proto Outcome shared by Bill and
// Reverse. The claim is nil-safe, so a refusal with no claim row (for example
// member_not_found) carries only rejected and reason.
func resultToProto(res Result) *claimsv1.Outcome {
	return &claimsv1.Outcome{
		Claim:    toProto(res.Claim),
		Rejected: res.Rejected,
		Reason:   res.Reason,
	}
}

// toProto converts a stored Claim to its proto form. The status is mapped to the
// proto enum, the service date is written back as YYYY-MM-DD, and the timestamps
// are converted. reversed_at stays nil until the claim is reversed, so a client
// can tell "not reversed" from a time. A nil c gives a nil message.
func toProto(c *Claim) *claimsv1.Claim {
	if c == nil {
		return nil
	}
	out := &claimsv1.Claim{
		Id:       c.ID.String(),
		MemberId: c.MemberID,
		Ndc:      c.NDC,
		Quantity: c.Quantity,
		// UTC() first, so a date loaded in a local zone still prints its own
		// calendar day. The DATE column has no time of day.
		ServiceDate:         c.ServiceDate.UTC().Format(serviceDateLayout),
		IngredientCostMinor: c.IngredientCost,
		Status:              statusToProto(c.Status),
		RejectReason:        c.RejectReason,
		PatientPayMinor:     c.PatientPay,
		PlanPaidMinor:       c.PlanPaid,
		SubmittedAt:         timestamppb.New(c.SubmittedAt),
	}
	if c.ReversedAt != nil {
		out.ReversedAt = timestamppb.New(*c.ReversedAt)
	}
	return out
}

// statusToProto maps a Go Status to the proto ClaimStatus enum. An unknown
// string maps to UNSPECIFIED instead of a guess, so a new database value shows
// up as UNSPECIFIED until this switch learns it.
func statusToProto(s Status) claimsv1.ClaimStatus {
	switch s {
	case StatusPaid:
		return claimsv1.ClaimStatus_CLAIM_STATUS_PAID
	case StatusRejected:
		return claimsv1.ClaimStatus_CLAIM_STATUS_REJECTED
	case StatusReversed:
		return claimsv1.ClaimStatus_CLAIM_STATUS_REVERSED
	default:
		return claimsv1.ClaimStatus_CLAIM_STATUS_UNSPECIFIED
	}
}
