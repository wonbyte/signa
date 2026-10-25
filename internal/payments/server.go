package payments

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wonbyte/signa/internal/idempotency"
	paymentsv1 "github.com/wonbyte/signa/internal/pb/payments/v1"
)

// This file is the gRPC edge of the payments service. It adapts the typed
// Service operations to the generated PaymentsServiceServer interface and
// decides which failures are the client's fault and which are ours.
//
// The mapping follows the contract in proto/payments/v1/payments.proto:
//
//   - A request whose shape is wrong (empty key, amount not positive, ttl not
//     positive, a payment id that does not parse) is codes.InvalidArgument. It
//     is refused before any Service call, so no idempotency key is claimed.
//   - A business refusal (S4 guard, expired hold, unknown payment) is NOT a gRPC
//     error. It is a normal response with rejected = true and a reason. The
//     checkout saga branches on that field, so a refusal must reach it as data.
//   - A key reused for a different request (idempotency.ErrRequestMismatch) is
//     codes.InvalidArgument: the client sent a bad request, not a retry.
//   - A key with a reserved system prefix (ErrReservedKey) is
//     codes.InvalidArgument. Nothing is claimed for it.
//   - Anything else is codes.Internal with a generic message. The real error is
//     logged on the server, and SQL text never reaches the client.
//
// gRPC errors are for transport and infrastructure failures and for malformed
// input. Business outcomes travel in the response body.
//
// The Outcome of a write is built from the service Result alone, never from a
// fresh read of the payment. The Result is the value stored under the
// idempotency key, so a retried key gets the first reply byte for byte (S1),
// not the payment as it is now. It also saves one database read per write.

// maxTTLSeconds is the largest ttl_seconds that fits in a time.Duration. A
// larger value would overflow when it is multiplied by time.Second and turn
// into a negative or tiny hold. Such a value is refused as InvalidArgument.
const maxTTLSeconds = int64(math.MaxInt64 / int64(time.Second))

// Server adapts Service to the generated PaymentsServiceServer interface. It
// holds the Service for the write operations and the pool for GetPayment.
//
// The embedded UnimplementedPaymentsServiceServer is required by the generated
// code (forward compatibility). It is embedded by value, as the generator
// expects, so a missing method fails at build time, not at run time.
type Server struct {
	// Embedding this type keeps the server compiling when the proto gains a
	// new RPC before this code has a method for it.
	paymentsv1.UnimplementedPaymentsServiceServer

	// svc runs the Authorize, Capture and Refund operations.
	svc *Service
	// pool is used by GetPayment only. Write replies come from the Result.
	pool *pgxpool.Pool
}

// NewServer returns a Server that runs writes on svc and reads on pool. The
// caller owns both and closes the pool after the gRPC server has stopped.
func NewServer(svc *Service, pool *pgxpool.Pool) *Server {
	return &Server{svc: svc, pool: pool}
}

// Authorize puts req.AmountMinor on hold for req.TtlSeconds. The key is the
// client idempotency key (S1). A retry with the same key gets the same payment.
//
// Authorize has no business rejections, so the outcome is always accepted. The
// returned payment is the full state in the Result, including released and
// expires_at.
func (s *Server) Authorize(ctx context.Context, req *paymentsv1.AuthorizeRequest) (*paymentsv1.AuthorizeResponse, error) {
	key, amount, ttl, err := parseAuthorizeRequest(req)
	if err != nil {
		return nil, err
	}

	res, err := s.svc.Authorize(ctx, key, amount, ttl)
	if err != nil {
		return nil, serviceError(ctx, "authorize", err)
	}

	return &paymentsv1.AuthorizeResponse{Outcome: outcome(res)}, nil
}

// Capture moves req.AmountMinor from the hold to the pharmacy for req.PaymentId.
// A refused capture (for example insufficient_authorization or hold_expired) is
// returned as a normal Outcome with rejected = true, not as an error.
func (s *Server) Capture(ctx context.Context, req *paymentsv1.CaptureRequest) (*paymentsv1.CaptureResponse, error) {
	key, id, amount, err := parseCaptureRequest(req)
	if err != nil {
		return nil, err
	}

	res, err := s.svc.Capture(ctx, key, id, amount)
	if err != nil {
		return nil, serviceError(ctx, "capture", err)
	}

	return &paymentsv1.CaptureResponse{Outcome: outcome(res)}, nil
}

// Refund moves req.AmountMinor from the pharmacy back to the patient for
// req.PaymentId. A refused refund (wrong_status, insufficient_capture) is a
// normal Outcome with rejected = true.
func (s *Server) Refund(ctx context.Context, req *paymentsv1.RefundRequest) (*paymentsv1.RefundResponse, error) {
	key, id, amount, err := parseRefundRequest(req)
	if err != nil {
		return nil, err
	}

	res, err := s.svc.Refund(ctx, key, id, amount)
	if err != nil {
		return nil, serviceError(ctx, "refund", err)
	}

	return &paymentsv1.RefundResponse{Outcome: outcome(res)}, nil
}

// Void releases whatever is still on hold. It needs a key and a payment id
// but no amount: the service releases the full remainder. It is the saga's
// compensation for Authorize, so it must be safe to call in any state.
func (s *Server) Void(ctx context.Context, req *paymentsv1.VoidRequest) (*paymentsv1.VoidResponse, error) {
	if req.GetIdempotencyKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	id, err := parsePaymentIDField(req.GetPaymentId())
	if err != nil {
		return nil, err
	}

	res, err := s.svc.Void(ctx, req.GetIdempotencyKey(), id)
	if err != nil {
		return nil, serviceError(ctx, "void", err)
	}

	return &paymentsv1.VoidResponse{Outcome: outcome(res)}, nil
}

// GetPayment reads one payment by id. An unknown id is codes.NotFound. This is
// a plain read with no idempotency key and no transaction.
func (s *Server) GetPayment(ctx context.Context, req *paymentsv1.GetPaymentRequest) (*paymentsv1.GetPaymentResponse, error) {
	id, err := parseGetPaymentRequest(req)
	if err != nil {
		return nil, err
	}

	p, err := GetPayment(ctx, s.pool, id)
	if err != nil {
		if errors.Is(err, ErrPaymentNotFound) {
			return nil, status.Error(codes.NotFound, "payment not found")
		}
		return nil, internalError(ctx, "get_payment", err)
	}
	return &paymentsv1.GetPaymentResponse{Payment: toProto(p)}, nil
}

// outcome builds the proto Outcome for a Result from a write, from the Result
// alone. It makes no database read: the Result is what is stored under the
// idempotency key (S1), so the first reply and every replay of it are built
// from the same bytes and are identical. The Result carries the full state
// (amounts, released, expires_at, captured_at), so nothing is missing.
//
// For a rejection of a payment that does not exist (reason not_found) the
// Result has no status, and the Payment field stays nil, as the proto
// contract allows.
func outcome(res Result) *paymentsv1.Outcome {
	out := &paymentsv1.Outcome{Rejected: res.Rejected, Reason: res.Reason}
	if res.Status != "" {
		out.Payment = resultToProto(res)
	}
	return out
}

// resultToProto converts the payment state in a Result to its proto form,
// the same shape toProto gives for a stored row. A zero ExpiresAt can only
// come from a reply stored before Result carried it; it is left unset on the
// wire rather than sent as the year-1 time. A zero CapturedAt means "not
// captured yet" and is left unset too (S9b).
func resultToProto(res Result) *paymentsv1.Payment {
	out := &paymentsv1.Payment{
		Id:              res.PaymentID.String(),
		Status:          statusToProto(res.Status),
		AuthorizedMinor: res.Authorized,
		CapturedMinor:   res.Captured,
		RefundedMinor:   res.Refunded,
		ReleasedMinor:   res.Released,
	}
	if !res.ExpiresAt.IsZero() {
		out.ExpiresAt = timestamppb.New(res.ExpiresAt)
	}
	if !res.CapturedAt.IsZero() {
		out.CapturedAt = timestamppb.New(res.CapturedAt)
	}
	return out
}

// parseAuthorizeRequest checks the shape of an AuthorizeRequest and returns the
// key, the amount and the ttl as Go values. Every failure is InvalidArgument.
// The checks run before any Service call, so a malformed request claims no key.
//
// ttl_seconds is capped at maxTTLSeconds so the conversion to time.Duration
// cannot overflow (see maxTTLSeconds).
func parseAuthorizeRequest(req *paymentsv1.AuthorizeRequest) (string, int64, time.Duration, error) {
	if err := checkKeyAndAmount(req.GetIdempotencyKey(), req.GetAmountMinor()); err != nil {
		return "", 0, 0, err
	}
	secs := req.GetTtlSeconds()
	if secs <= 0 {
		return "", 0, 0, status.Error(codes.InvalidArgument, "ttl_seconds must be positive")
	}
	if secs > maxTTLSeconds {
		return "", 0, 0, status.Error(codes.InvalidArgument, "ttl_seconds is too large")
	}
	return req.GetIdempotencyKey(), req.GetAmountMinor(), time.Duration(secs) * time.Second, nil
}

// parseCaptureRequest checks a CaptureRequest and parses its payment id. It
// returns the key, the id and the amount. Every failure is InvalidArgument.
func parseCaptureRequest(req *paymentsv1.CaptureRequest) (string, PaymentID, int64, error) {
	if err := checkKeyAndAmount(req.GetIdempotencyKey(), req.GetAmountMinor()); err != nil {
		return "", PaymentID{}, 0, err
	}
	id, err := parsePaymentIDField(req.GetPaymentId())
	if err != nil {
		return "", PaymentID{}, 0, err
	}
	return req.GetIdempotencyKey(), id, req.GetAmountMinor(), nil
}

// parseRefundRequest checks a RefundRequest and parses its payment id. It
// returns the key, the id and the amount. Every failure is InvalidArgument.
func parseRefundRequest(req *paymentsv1.RefundRequest) (string, PaymentID, int64, error) {
	if err := checkKeyAndAmount(req.GetIdempotencyKey(), req.GetAmountMinor()); err != nil {
		return "", PaymentID{}, 0, err
	}
	id, err := parsePaymentIDField(req.GetPaymentId())
	if err != nil {
		return "", PaymentID{}, 0, err
	}
	return req.GetIdempotencyKey(), id, req.GetAmountMinor(), nil
}

// parseGetPaymentRequest parses the payment id of a GetPaymentRequest. A bad id
// is InvalidArgument.
func parseGetPaymentRequest(req *paymentsv1.GetPaymentRequest) (PaymentID, error) {
	return parsePaymentIDField(req.GetPaymentId())
}

// checkKeyAndAmount is the shape check shared by the three write requests. The
// key must not be empty, because the key is what makes a retry safe (S1). The
// amount must be positive, because money is never zero or negative here (S4).
// Service also checks the amount, but the gRPC layer checks it first so the
// client gets InvalidArgument and not a Go error text.
func checkKeyAndAmount(key string, amount int64) error {
	if key == "" {
		return status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	if amount <= 0 {
		return status.Error(codes.InvalidArgument, "amount_minor must be positive")
	}
	return nil
}

// parsePaymentIDField parses the text payment id from a request. It accepts only
// the canonical 36-character UUID form. The parse error is not sent to the
// client: it names internal positions, and the message below says the same thing
// in terms the client needs.
func parsePaymentIDField(raw string) (PaymentID, error) {
	id, err := ParsePaymentID(raw)
	if err != nil {
		return PaymentID{}, status.Error(codes.InvalidArgument, "payment_id must be a canonical UUID")
	}
	return id, nil
}

// serviceError maps an error returned by a Service write to a gRPC status. The
// three client errors (bad amount, reused key, reserved key) are
// InvalidArgument, and everything else is Internal. The function never
// returns a business refusal; those come back as a Result with Rejected set,
// and they never reach this function.
func serviceError(ctx context.Context, op string, err error) error {
	// ErrInvalidAmount can only come back here if the gRPC check missed it. It
	// is still a client error, so it maps to the same code.
	if errors.Is(err, ErrInvalidAmount) {
		return status.Error(codes.InvalidArgument, "amount_minor must be positive")
	}
	// errors.Is looks through the %w wrapping that runOperation and Claim add.
	// A reused key is the client's bug: the same key must carry the same
	// request, so the reply says so, and the client can pick a new key.
	if errors.Is(err, idempotency.ErrRequestMismatch) {
		return status.Error(codes.InvalidArgument, "idempotency_key was reused for a different request")
	}
	// A key in the system txn namespace could collide with a ledger txn of
	// the sweeper (see ErrReservedKey). The client must pick another key.
	if errors.Is(err, ErrReservedKey) {
		return status.Error(codes.InvalidArgument, "idempotency_key uses a reserved prefix")
	}
	return internalError(ctx, op, err)
}

// internalError logs the real error on the server and returns a generic
// codes.Internal to the client. The real error may hold SQL text, table names
// or driver details. None of that goes to the client, so the response has no
// information an attacker could use.
func internalError(ctx context.Context, op string, err error) error {
	slog.ErrorContext(ctx, "payments grpc: operation failed", "op", op, "error", err)
	return status.Error(codes.Internal, "internal error")
}

// toProto converts a stored Payment to its proto form. Status is mapped to the
// proto enum, the times are converted to timestamps, and all four amounts are
// copied (authorized, captured, refunded, released). captured_at stays nil until
// the first capture, so a nil CapturedAt on the Go side stays nil on the wire.
// A nil p gives a nil message.
func toProto(p *Payment) *paymentsv1.Payment {
	if p == nil {
		return nil
	}
	out := &paymentsv1.Payment{
		Id:              p.ID.String(),
		Status:          statusToProto(p.Status),
		AuthorizedMinor: p.Authorized,
		CapturedMinor:   p.Captured,
		RefundedMinor:   p.Refunded,
		ReleasedMinor:   p.Released,
		ExpiresAt:       timestamppb.New(p.ExpiresAt),
	}
	// Only a payment that was captured has captured_at (S9b). Leave the field
	// unset otherwise, so a client can tell "not captured yet" from a time.
	if p.CapturedAt != nil {
		out.CapturedAt = timestamppb.New(*p.CapturedAt)
	}
	return out
}

// statusToProto maps a Go Status to the proto PaymentStatus enum. An unknown
// string maps to UNSPECIFIED instead of a guess, so a new database value shows
// up as UNSPECIFIED until this switch learns it.
func statusToProto(s Status) paymentsv1.PaymentStatus {
	switch s {
	case StatusAuthorized:
		return paymentsv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED
	case StatusCaptured:
		return paymentsv1.PaymentStatus_PAYMENT_STATUS_CAPTURED
	case StatusRefunded:
		return paymentsv1.PaymentStatus_PAYMENT_STATUS_REFUNDED
	case StatusExpired:
		return paymentsv1.PaymentStatus_PAYMENT_STATUS_EXPIRED
	case StatusVoided:
		return paymentsv1.PaymentStatus_PAYMENT_STATUS_VOIDED
	default:
		return paymentsv1.PaymentStatus_PAYMENT_STATUS_UNSPECIFIED
	}
}
