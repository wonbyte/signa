package remittance

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wonbyte/signa/internal/idempotency"
	remittancev1 "github.com/wonbyte/signa/internal/pb/remittance/v1"
)

// This file is the gRPC edge of the remittance service. It adapts the typed
// Service operations to the generated RemittanceServiceServer interface and
// decides which failures are the client's fault and which are ours. It follows
// the same mapping as internal/claims/server.go.
//
// The mapping follows the contract in proto/remittance/v1/remittance.proto:
//
//   - A request whose shape is wrong (empty key, a claim id that does not parse,
//     an amount that is not positive) is codes.InvalidArgument. It is refused
//     before any Service call, so no idempotency key is claimed (S1).
//   - A business refusal (not_found, over_billed, claim_reversed) is NOT a gRPC
//     error. It is a normal response with rejected = true and a reason. The
//     caller branches on that field, so a refusal must reach it as data.
//   - A key reused for a different request (idempotency.ErrRequestMismatch) is
//     codes.InvalidArgument: the client sent a bad request, not a retry.
//   - An unknown claim on GetSettlement is codes.NotFound, because GetSettlement
//     is a plain read with no outcome to carry a rejection.
//   - Anything else is codes.Internal with a generic message. The real error is
//     logged on the server, and SQL text never reaches the client.
//
// The rule IDs below refer to spec/README.md. S10 (0 <= settled <= billed) is
// enforced by the database (remit_lines_bounded_trg), so the wire contract only
// has to report what the Service decided. S2 (append-only lines) is enforced by
// the trigger on remit_lines.

// Server adapts Service to the generated RemittanceServiceServer interface. It
// holds the Service for the write operation and the pool for the one read
// (GetSettlement).
//
// The embedded UnimplementedRemittanceServiceServer is required by the generated
// code (forward compatibility). It is embedded by value, as the generator
// expects, so a missing method fails at build time, not at run time.
type Server struct {
	// Embedding this type keeps the server compiling when the proto gains a new
	// RPC before this code has a method for it.
	remittancev1.UnimplementedRemittanceServiceServer

	// svc runs RecordRemittance.
	svc *Service
	// pool is used by GetSettlement. It is passed to GetSettlement as the DBTX.
	pool *pgxpool.Pool
}

// NewServer returns a Server that runs writes on svc and reads on pool. The
// caller owns both and closes the pool after the gRPC server has stopped.
func NewServer(svc *Service, pool *pgxpool.Pool) *Server {
	return &Server{svc: svc, pool: pool}
}

// RecordRemittance appends one settlement line for a claim (S10). It is a write
// under an idempotency key (S1), so a retry with the same key returns the stored
// reply and records nothing new. A refusal (not_found, over_billed,
// claim_reversed) is a normal Outcome with rejected = true.
func (s *Server) RecordRemittance(ctx context.Context, req *remittancev1.RecordRemittanceRequest) (*remittancev1.RecordRemittanceResponse, error) {
	key, id, amount, err := parseRecordRequest(req)
	if err != nil {
		return nil, err
	}

	res, err := s.svc.RecordRemittance(ctx, key, id, amount)
	if err != nil {
		return nil, serviceError(ctx, "record_remittance", err)
	}
	return &remittancev1.RecordRemittanceResponse{Outcome: resultToProto(res)}, nil
}

// GetSettlement reads the settlement of one claim: its status, what was billed
// to the plan, what has been settled, and the lines behind the settled amount.
// An unknown claim is codes.NotFound. This is a plain read with no idempotency
// key and no transaction.
func (s *Server) GetSettlement(ctx context.Context, req *remittancev1.GetSettlementRequest) (*remittancev1.GetSettlementResponse, error) {
	id, err := parseClaimIDField(req.GetClaimId())
	if err != nil {
		return nil, err
	}

	st, err := GetSettlement(ctx, s.pool, id)
	if err != nil {
		// ErrNotFound is the one expected miss. Everything else is ours and is
		// logged, not sent to the client.
		if errors.Is(err, ErrNotFound) {
			return nil, status.Error(codes.NotFound, "claim not found")
		}
		return nil, internalError(ctx, "get_settlement", err)
	}
	return &remittancev1.GetSettlementResponse{Settlement: toProto(st)}, nil
}

// parseRecordRequest checks a RecordRemittanceRequest and returns the key, the
// parsed claim id and the amount. Every check runs before any Service call, so a
// malformed request claims no key (S1). The amount must be positive: a zero or
// negative remittance is not a payment, and the adjustment job (S10b) is the only
// writer of negative lines.
func parseRecordRequest(req *remittancev1.RecordRemittanceRequest) (string, ClaimID, int64, error) {
	if err := checkKey(req.GetIdempotencyKey()); err != nil {
		return "", ClaimID{}, 0, err
	}
	id, err := parseClaimIDField(req.GetClaimId())
	if err != nil {
		return "", ClaimID{}, 0, err
	}
	// The same rule as ErrInvalidAmount in the Service. Checked here too, so the
	// refusal is decided before the idempotency key is claimed.
	if req.GetAmountMinor() <= 0 {
		return "", ClaimID{}, 0, status.Error(codes.InvalidArgument, "amount_minor must be positive")
	}
	return req.GetIdempotencyKey(), id, req.GetAmountMinor(), nil
}

// checkKey rejects an empty idempotency key. The key is what makes a retry safe
// (S1), so a write without one could run twice.
func checkKey(key string) error {
	if key == "" {
		return status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	return nil
}

// parseClaimIDField parses the text claim id from a request. It accepts only the
// canonical 36-character UUID form. The parse error is not sent to the client;
// the message says the same thing in the client's terms.
func parseClaimIDField(raw string) (ClaimID, error) {
	id, err := ParseClaimID(raw)
	if err != nil {
		return ClaimID{}, status.Error(codes.InvalidArgument, "claim_id must be a canonical UUID")
	}
	return id, nil
}

// serviceError maps an error returned by a Service write to a gRPC status. The
// client errors are InvalidArgument; everything else is Internal. Business
// refusals never reach this function, because they come back as a Result with
// Rejected set.
func serviceError(ctx context.Context, op string, err error) error {
	// ErrInvalidAmount can only come back here if the checks above missed a case.
	// It is still a client error, and the client sees the sentinel text only.
	if errors.Is(err, ErrInvalidAmount) {
		return status.Error(codes.InvalidArgument, ErrInvalidAmount.Error())
	}
	// A reused key is the client's bug: the same key must carry the same request,
	// so the reply says so, and the client can pick a new key.
	if errors.Is(err, idempotency.ErrRequestMismatch) {
		return status.Error(codes.InvalidArgument, "idempotency_key was reused for a different request")
	}
	return internalError(ctx, op, err)
}

// internalError logs the real error on the server and returns a generic
// codes.Internal to the client. The real error may hold SQL text, table names or
// driver details. None of that goes to the client.
func internalError(ctx context.Context, op string, err error) error {
	slog.ErrorContext(ctx, "remittance grpc: operation failed", "op", op, "error", err)
	return status.Error(codes.Internal, "internal error")
}

// resultToProto converts a write Result to the proto Outcome. The settlement is
// nil-safe: a not_found refusal has no settlement and carries only rejected and
// reason.
func resultToProto(res Result) *remittancev1.Outcome {
	return &remittancev1.Outcome{
		Settlement: toProto(res.Settlement),
		Rejected:   res.Rejected,
		Reason:     res.Reason,
	}
}

// toProto converts a stored Settlement to its proto form. The status is mapped
// to the proto enum, the amounts are integer minor units, and each line keeps its
// own timestamp. The lines are copied in the order the Service returns them, so
// the client sees the order the lines were written in. A nil s gives a nil
// message.
func toProto(s *Settlement) *remittancev1.Settlement {
	if s == nil {
		return nil
	}
	out := &remittancev1.Settlement{
		ClaimId:      s.ClaimID.String(),
		MemberId:     s.MemberID,
		Status:       statusToProto(s.Status),
		BilledMinor:  s.Billed,
		SettledMinor: s.Settled,
		Lines:        make([]*remittancev1.SettlementLine, 0, len(s.Lines)),
	}
	for _, l := range s.Lines {
		out.Lines = append(out.Lines, &remittancev1.SettlementLine{
			AmountMinor: l.Amount,
			TxnId:       l.TxnID,
			CreatedAt:   timestamppb.New(l.CreatedAt),
		})
	}
	return out
}

// statusToProto maps a Go Status to the proto SettlementStatus enum. An unknown
// string maps to UNSPECIFIED instead of a guess, so a new value shows up as
// UNSPECIFIED until this switch learns it.
func statusToProto(s Status) remittancev1.SettlementStatus {
	switch s {
	case StatusBilled:
		return remittancev1.SettlementStatus_SETTLEMENT_STATUS_BILLED
	case StatusReversed:
		return remittancev1.SettlementStatus_SETTLEMENT_STATUS_REVERSED
	default:
		return remittancev1.SettlementStatus_SETTLEMENT_STATUS_UNSPECIFIED
	}
}
