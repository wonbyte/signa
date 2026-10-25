package checkout

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// This file is the HTTP/JSON edge of the checkout service. It only parses
// requests, calls the Store, and writes responses. It holds no saga logic:
// the saga runs in the Runner, and the Store owns the checkout rows. The
// handler kicks the runner after a create so the saga starts at once instead
// of waiting for the next runner tick.
//
// The API uses net/http only, with Go 1.22 method patterns such as
// "POST /v1/checkouts". Money crosses the wire as int64 minor units (cents);
// it is never a float, so a value like 10.5 is refused at decode time.

// maxBodyBytes caps the size of a POST body. A checkout request is a few
// hundred bytes, so 1 MiB is generous. The cap, enforced by
// http.MaxBytesReader, stops a client from making the server read an
// unbounded body.
const maxBodyBytes = 1 << 20

// serviceDateLayout is the Go reference layout for YYYY-MM-DD, the only date
// form the API accepts. time.Parse rejects anything with extra text, so
// "2024-05-01T00:00:00Z" is refused.
const serviceDateLayout = "2006-01-02"

// errBodyTrailing is returned when the POST body holds more than one JSON
// value, for example two objects back to back. One request is one object.
var errBodyTrailing = errors.New("request body must hold exactly one JSON object")

// Handler serves the JSON API. kick, when non-nil, is called after a create so
// the saga starts at once instead of waiting for the next runner tick. kick
// runs in its own goroutine with its own context (see kickAsync), so it must
// not depend on the request context, which ends when the response is written.
type Handler struct {
	// store holds the checkout rows. Every read and create goes through it.
	store *Store
	// kick starts the saga for a new checkout. It may be nil, in which case the
	// runner picks the checkout up on its next tick.
	kick func(ctx context.Context, id CheckoutID)
	// logger receives the error logs of the handler. Request logs go through
	// logRequests, which uses the same logger.
	logger *slog.Logger
	// defaultTimeout is the saga deadline (CreateRequest.Timeout) and also the
	// bound on one kick. A saga still running past it is compensated.
	defaultTimeout time.Duration

	// kickMu guards kickCtx, kicksClosed and the Add calls on kicks, so that
	// WaitKicks never races with a new kick starting.
	kickMu sync.Mutex
	// kickCtx is the parent context of every kick. It is the process run
	// context (BindKicks), so a shutdown cancels kicks in flight. It is
	// context.Background until BindKicks is called.
	kickCtx context.Context
	// kicksClosed is set by WaitKicks. After it, no new kick starts; the
	// runner picks those checkouts up after the restart.
	kicksClosed bool
	// kicks counts the kick goroutines still running.
	kicks sync.WaitGroup
}

// NewHandler returns a Handler backed by store. kick may be nil. defaultTimeout
// is the saga deadline given to each new checkout. A nil logger falls back to
// slog.Default, so a caller that does not care about logs can pass nil.
func NewHandler(store *Store, kick func(ctx context.Context, id CheckoutID), defaultTimeout time.Duration, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{store: store, kick: kick, logger: logger, defaultTimeout: defaultTimeout, kickCtx: context.Background()}
}

// BindKicks makes ctx the parent context of every kick. The service passes its
// run context, so a shutdown cancels the kicks together with the runner. A
// cancelled kick leaves its step as an unknown outcome, which the runner
// resolves after the restart with the same idempotency key (Observe), so
// cancelling is safe. Call it before the server starts.
func (h *Handler) BindKicks(ctx context.Context) {
	h.kickMu.Lock()
	defer h.kickMu.Unlock()
	h.kickCtx = ctx
}

// WaitKicks stops new kicks from starting and waits for the running ones to
// return. The service calls it after it cancelled the kick context and before
// it closes the gRPC connections and the database pool, so no kick is cut off
// in the middle of a transaction by a closed connection.
func (h *Handler) WaitKicks() {
	h.kickMu.Lock()
	h.kicksClosed = true
	h.kickMu.Unlock()
	h.kicks.Wait()
}

// Routes returns the full HTTP handler: the three API routes wrapped in the
// request logger and the panic recovery. The logger is the outer layer, so it
// records the 500 that the recovery writes after a panic.
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	// The method is part of the pattern, so a GET on /v1/checkouts gets a 405
	// from the mux without any handler code.
	mux.HandleFunc("POST /v1/checkouts", h.createCheckout)
	mux.HandleFunc("GET /v1/checkouts/{id}", h.getCheckout)
	mux.HandleFunc("GET /healthz", h.healthz)
	return logRequests(h.logger, recoverPanics(h.logger, mux))
}

// createBody is the JSON body of POST /v1/checkouts. Field names are the wire
// names. Quantity is int32 and the money field is int64, so a JSON float or an
// out-of-range number fails to decode and the client gets a 400.
type createBody struct {
	// MemberID is the member the fill is for.
	MemberID string `json:"member_id"`
	// NDC is the National Drug Code of the drug dispensed.
	NDC string `json:"ndc"`
	// Quantity is the number of units dispensed. It must be positive.
	Quantity int32 `json:"quantity"`
	// ServiceDate is the day of the fill, as YYYY-MM-DD.
	ServiceDate string `json:"service_date"`
	// IngredientCostMinor is the full price of the fill in minor units. It
	// must be positive. Never a float (rule S3 and design fact 8).
	IngredientCostMinor int64 `json:"ingredient_cost_minor"`
}

// apiErrorBody is the error envelope every non-2xx response uses, so a client
// parses one shape: {"error": {"code": ..., "message": ...}}.
type apiErrorBody struct {
	// Error holds the code and the message.
	Error apiErrorDetail `json:"error"`
}

// apiErrorDetail is the inside of the error envelope. Code is a stable,
// machine-readable word. Message is for a human and never holds driver or SQL
// text.
type apiErrorDetail struct {
	// Code is a stable machine-readable code such as "invalid_request".
	Code string `json:"code"`
	// Message is a short human-readable sentence.
	Message string `json:"message"`
}

// checkoutResponse is the JSON shape of one checkout, the same for POST and
// GET. toJSON builds it from a *Checkout. The pointer fields become JSON null
// when unset, so a client can tell "not known yet" from zero.
type checkoutResponse struct {
	// ID is the checkout id in canonical 8-4-4-4-12 hex form.
	ID string `json:"id"`
	// State is running, done, compensating or compensated.
	State string `json:"state"`
	// MemberID echoes the request.
	MemberID string `json:"member_id"`
	// NDC echoes the request.
	NDC string `json:"ndc"`
	// Quantity echoes the request.
	Quantity int32 `json:"quantity"`
	// ServiceDate is YYYY-MM-DD.
	ServiceDate string `json:"service_date"`
	// IngredientCostMinor echoes the request, in minor units.
	IngredientCostMinor int64 `json:"ingredient_cost_minor"`
	// Steps is the status of each saga step, in forward order.
	Steps stepsResponse `json:"steps"`
	// ClaimID is the claim the bill step created, or null.
	ClaimID *string `json:"claim_id"`
	// PaymentID is the payment the authorize step created, or null.
	PaymentID *string `json:"payment_id"`
	// PatientPayMinor is the copay the claims service set, or null while
	// unknown.
	PatientPayMinor *int64 `json:"patient_pay_minor"`
	// FailureReason says why the saga compensated, or null.
	FailureReason *string `json:"failure_reason"`
	// Attempts counts the unknown outcomes of the current step; it goes back
	// to zero when the step is decided.
	Attempts int `json:"attempts"`
	// DeadlineAt is when a saga still running is compensated (RFC 3339).
	DeadlineAt string `json:"deadline_at"`
	// CreatedAt is when the checkout was created (RFC 3339).
	CreatedAt string `json:"created_at"`
	// UpdatedAt is when the checkout row last changed (RFC 3339).
	UpdatedAt string `json:"updated_at"`
}

// stepsResponse is the step status block of checkoutResponse. Each value is
// pending, done, failed or undone.
type stepsResponse struct {
	// Bill is the status of the claim step (B1 at the claims service).
	Bill string `json:"bill"`
	// Authorize is the status of the hold step at the payments service.
	Authorize string `json:"authorize"`
	// Capture is the status of the capture step at the payments service.
	Capture string `json:"capture"`
}

// toJSON converts a stored checkout into its wire shape. It is the one place
// that decides the field names, the time format and the null rules, so POST and
// GET cannot drift apart.
func toJSON(c *Checkout) checkoutResponse {
	return checkoutResponse{
		ID:                  c.ID.String(),
		State:               string(c.State),
		MemberID:            c.MemberID,
		NDC:                 c.NDC,
		Quantity:            c.Quantity,
		ServiceDate:         c.ServiceDate.Format(serviceDateLayout),
		IngredientCostMinor: c.IngredientCost,
		Steps: stepsResponse{
			Bill:      string(c.BillStep),
			Authorize: string(c.AuthorizeStep),
			Capture:   string(c.CaptureStep),
		},
		ClaimID:         c.ClaimID,
		PaymentID:       c.PaymentID,
		PatientPayMinor: c.PatientPay,
		FailureReason:   c.FailureReason,
		Attempts:        c.Attempts,
		DeadlineAt:      formatTime(c.DeadlineAt),
		CreatedAt:       formatTime(c.CreatedAt),
		UpdatedAt:       formatTime(c.UpdatedAt),
	}
}

// formatTime renders t as RFC 3339 in UTC. UTC keeps every response on one
// clock, whatever zone the database session runs in.
func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// createCheckout handles POST /v1/checkouts. It reads the Idempotency-Key
// header, decodes and validates the body, and creates the checkout through the
// Store. A new checkout gets 202 Accepted and a Location header, and the saga
// is kicked. A replayed key gets 200 with the stored checkout and no new saga
// (S1). A key reused with a different body gets 422.
func (h *Handler) createCheckout(w http.ResponseWriter, r *http.Request) {
	// The idempotency key is required. Trimming means a header of only spaces
	// counts as missing, so the key is never the empty string in the store.
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		httpError(w, http.StatusBadRequest, "invalid_request", "Idempotency-Key header is required")
		return
	}

	body, err := decodeCreateBody(w, r)
	if err != nil {
		// A body over the cap is a different problem from bad JSON, so it gets
		// its own status: 413 tells the client to send less, not to fix a field.
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			httpError(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body exceeds 1 MiB")
			return
		}
		httpError(w, http.StatusBadRequest, "invalid_request", "invalid JSON body: "+err.Error())
		return
	}

	req, err := buildCreateRequest(key, body, h.defaultTimeout)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	// Store.Create does the S1 claim in one transaction. created is false on a
	// replay, so the same checkout comes back and no second saga starts.
	co, created, err := h.store.Create(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, ErrKeyReused):
			httpError(w, http.StatusUnprocessableEntity, "idempotency_key_reused",
				"Idempotency-Key was already used for a different request")
		case errors.Is(err, ErrInvalidRequest):
			httpError(w, http.StatusBadRequest, "invalid_request", "invalid request")
		default:
			// The real error goes to the log. The client gets a generic message,
			// so SQL and driver text never leave the server.
			h.logger.ErrorContext(r.Context(), "checkout: create", "error", err)
			httpError(w, http.StatusInternalServerError, "internal", "internal error")
		}
		return
	}

	if !created {
		// Replay: the key was seen before, so return the stored checkout as it is
		// now. 200 tells the client nothing new started.
		writeJSON(w, http.StatusOK, toJSON(co))
		return
	}

	// New checkout: point the client at the resource, then start the saga so it
	// does not wait for the next runner tick. The kick runs after the response
	// is decided and never blocks it.
	w.Header().Set("Location", "/v1/checkouts/"+co.ID.String())
	if h.kick != nil {
		h.kickAsync(co.ID)
	}
	writeJSON(w, http.StatusAccepted, toJSON(co))
}

// decodeCreateBody reads the POST body into a createBody. It caps the size with
// http.MaxBytesReader, refuses unknown fields so a typo such as "ndcc" is an
// error and not a silent empty field, and refuses a second JSON value after the
// first. The caller turns any error into a response.
func decodeCreateBody(w http.ResponseWriter, r *http.Request) (createBody, error) {
	// MaxBytesReader makes a read past the cap fail with *http.MaxBytesError and
	// tells the server to close the connection after the response. w is passed
	// so it can do that.
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	// DisallowUnknownFields turns a misspelled key into an error, so a client
	// that sends "ingredient_cost" by mistake gets a 400 and not a zero cost.
	dec.DisallowUnknownFields()

	var b createBody
	if err := dec.Decode(&b); err != nil {
		return createBody{}, err
	}
	// A second Decode must hit io.EOF. Anything else means the body held more
	// than one value, which is refused. This decodes into an empty struct so the
	// second value is read and thrown away.
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return createBody{}, errBodyTrailing
	}
	return b, nil
}

// buildCreateRequest checks the fields of a create body and turns it into the
// Store's CreateRequest. The error text is for the client, so it names the
// field and never names internal state. The checks mirror the schema CHECKs
// (quantity and cost positive, date valid), so a bad request fails here
// with a clear 400 instead of a database error.
func buildCreateRequest(key string, b createBody, timeout time.Duration) (CreateRequest, error) {
	if strings.TrimSpace(b.MemberID) == "" {
		return CreateRequest{}, errors.New("member_id is required")
	}
	if strings.TrimSpace(b.NDC) == "" {
		return CreateRequest{}, errors.New("ndc is required")
	}
	if b.Quantity <= 0 {
		return CreateRequest{}, errors.New("quantity must be positive")
	}
	if b.IngredientCostMinor <= 0 {
		return CreateRequest{}, errors.New("ingredient_cost_minor must be positive")
	}
	// Parse the date strictly. time.Parse with this layout accepts only a bare
	// YYYY-MM-DD and rejects impossible days such as 2024-02-30.
	date, err := time.Parse(serviceDateLayout, b.ServiceDate)
	if err != nil {
		return CreateRequest{}, errors.New("service_date must be YYYY-MM-DD")
	}
	return CreateRequest{
		IdempotencyKey: key,
		MemberID:       b.MemberID,
		NDC:            b.NDC,
		Quantity:       b.Quantity,
		ServiceDate:    date,
		IngredientCost: b.IngredientCostMinor,
		Timeout:        timeout,
	}, nil
}

// getCheckout handles GET /v1/checkouts/{id}. A malformed id and an unknown id
// both get 404, so a client cannot tell a bad id from a missing row by the
// status code, and a bad id never reaches the database.
func (h *Handler) getCheckout(w http.ResponseWriter, r *http.Request) {
	id, err := ParseCheckoutID(r.PathValue("id"))
	if err != nil {
		httpError(w, http.StatusNotFound, "not_found", "checkout not found")
		return
	}
	co, err := h.store.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			httpError(w, http.StatusNotFound, "not_found", "checkout not found")
			return
		}
		h.logger.ErrorContext(r.Context(), "checkout: get", "error", err)
		httpError(w, http.StatusInternalServerError, "internal", "internal error")
		return
	}
	writeJSON(w, http.StatusOK, toJSON(co))
}

// healthz handles GET /healthz. It says only that the process answers. It does
// not ping the database, so a database outage does not restart every replica.
func (h *Handler) healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok")
}

// kickAsync starts the saga for id in a goroutine, so the create request is not
// held open while the first steps run. The goroutine gets its own context,
// derived from the kick context (BindKicks) and bounded by defaultTimeout,
// because the request context ends as soon as the response is written. The
// goroutine is counted, so WaitKicks can wait for it at shutdown. A panic in kick is recovered and logged here, because a
// panic in a goroutine is not caught by the request recovery and would kill the
// process.
func (h *Handler) kickAsync(id CheckoutID) {
	// Register the goroutine under the lock, so WaitKicks either sees it or
	// prevents it. A WaitGroup must not get an Add while Wait may already be
	// running with a zero count.
	h.kickMu.Lock()
	if h.kicksClosed {
		h.kickMu.Unlock()
		return
	}
	parent := h.kickCtx
	h.kicks.Add(1)
	h.kickMu.Unlock()

	go func() {
		defer h.kicks.Done()
		defer func() {
			if rec := recover(); rec != nil {
				h.logger.Error("checkout: kick panic", "id", id.String(), "panic", fmt.Sprint(rec))
			}
		}()
		ctx, cancel := context.WithTimeout(parent, h.defaultTimeout)
		defer cancel()
		h.kick(ctx, id)
	}()
}

// writeJSON writes v as a JSON body with the given status. It sets the
// Content-Type header first, because headers cannot change once WriteHeader has
// run. An encode error is dropped: the status is already on the wire, and the
// only cause is a client that went away.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// httpError writes the standard error envelope with the given status, code and
// message. Every error response goes through here, so the shape is the same
// everywhere.
func httpError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, apiErrorBody{Error: apiErrorDetail{Code: code, Message: message}})
}

// statusWriter wraps an http.ResponseWriter and remembers the status code, so
// the request logger can log what the handler really sent. Status defaults to
// 200, which is what net/http sends when a handler writes a body without
// calling WriteHeader.
type statusWriter struct {
	// ResponseWriter is the writer being wrapped. Embedding it keeps the
	// optional interfaces working by delegation.
	http.ResponseWriter
	// status is the first status code written, or 200 if none was.
	status int
	// wrote is true once the header has been sent. Later WriteHeader calls are
	// superfluous and must not overwrite the logged status.
	wrote bool
}

// WriteHeader records the status on the first call and passes it on.
func (sw *statusWriter) WriteHeader(code int) {
	if !sw.wrote {
		sw.status = code
		sw.wrote = true
	}
	sw.ResponseWriter.WriteHeader(code)
}

// Write records an implicit 200 when the handler writes a body without a
// header, then passes the bytes on.
func (sw *statusWriter) Write(b []byte) (int, error) {
	if !sw.wrote {
		sw.status = http.StatusOK
		sw.wrote = true
	}
	return sw.ResponseWriter.Write(b)
}

// logRequests is the request logging middleware. After each request it logs the
// method, the path, the status and the duration with slog, and the trace id when
// a span is active. The idempotency key
// and the body are not logged: the key can be a sensitive client value and the
// body holds member data.
func logRequests(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		attrs := []any{
			"method", r.Method,
			"path", r.URL.Path,
			"status", sw.status,
			"duration", time.Since(start).String(),
		}
		// The span is on r's context: the telemetry wrapper sits outside this middleware
		// and starts it. The trace id ties this line to the trace in the collector. With
		// tracing off the span context is invalid, so the field is left out.
		if sc := trace.SpanContextFromContext(r.Context()); sc.IsValid() {
			attrs = append(attrs, "trace_id", sc.TraceID().String())
		}
		logger.Info("checkout: request", attrs...)
	})
}

// recoverPanics is the panic recovery middleware. A panic in a handler becomes
// a logged error and a 500 response, so one bad request cannot take the process
// down. http.ErrAbortHandler is re-panicked, because net/http uses it on purpose
// to abort a response quietly, and turning it into a 500 would be wrong.
func recoverPanics(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			rec := recover()
			if rec == nil {
				return
			}
			if rec == http.ErrAbortHandler {
				panic(rec)
			}
			logger.Error("checkout: panic",
				"method", r.Method,
				"path", r.URL.Path,
				"panic", fmt.Sprint(rec),
			)
			// If the handler already sent the header, net/http logs a superfluous
			// WriteHeader and the body is appended. That only happens after a
			// partial response, and the log line above is still the record.
			httpError(w, http.StatusInternalServerError, "internal", "internal error")
		}()
		next.ServeHTTP(w, r)
	})
}
