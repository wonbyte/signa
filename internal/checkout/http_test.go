package checkout

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wonbyte/signa/internal/testdb"
)

// These tests drive the HTTP edge through httptest against the real checkout
// database (testdb.Pool). They skip unless SIGNA_TEST_CHECKOUT_DSN is set. The
// kick is nil, so no saga runs: these tests cover only the edge, and the
// end-to-end test covers the saga.

// httpValidBody is a request the handler must accept. It is the same fill the
// claims tests bill against, so the e2e tests can reuse the fixture.
const httpValidBody = `{"member_id":"m1","ndc":"00002-3228-30","quantity":30,"service_date":"2024-05-01","ingredient_cost_minor":2500}`

// httpSetup returns a test server backed by a migrated, empty checkout database.
// The server is closed when the test ends. The store is returned too, so a test
// can read rows directly.
func httpSetup(t *testing.T) (*httptest.Server, *Store) {
	t.Helper()
	pool := testdb.Pool(t, "checkout", "checkouts", "outbox", "inbox")
	store := NewStore(pool)
	// Discard the logs: the tests check responses, and a logged 500 is expected in
	// one case without it being a failure.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := NewHandler(store, nil, time.Minute, logger)
	srv := httptest.NewServer(handler.Routes())
	t.Cleanup(srv.Close)
	return srv, store
}

// httpDo sends one request and returns the status, the headers and the body.
// An empty key means the Idempotency-Key header is not sent at all, which the
// missing-header test needs. The body is read fully and the response closed.
func httpDo(t *testing.T, srv *httptest.Server, method, path, key, body string) (int, http.Header, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = bytes.NewBufferString(body)
	}
	req, err := http.NewRequest(method, srv.URL+path, rdr)
	if err != nil {
		t.Fatalf("http.NewRequest: %v", err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp.StatusCode, resp.Header, raw
}

// httpErrCode returns the error code in a standard error envelope. It fails the
// test when the body is not that envelope, so a handler that returns plain text
// on an error is caught.
func httpErrCode(t *testing.T, raw []byte) string {
	t.Helper()
	var env apiErrorBody
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("error body is not JSON: %v (body %s)", err, raw)
	}
	if env.Error.Code == "" || env.Error.Message == "" {
		t.Fatalf("error envelope incomplete: %s", raw)
	}
	return env.Error.Code
}

// httpCreate posts a valid fill under key and returns the new checkout id from
// the 202 response. It fails the test on any other status.
func httpCreate(t *testing.T, srv *httptest.Server, key string) string {
	t.Helper()
	status, _, raw := httpDo(t, srv, http.MethodPost, "/v1/checkouts", key, httpValidBody)
	if status != http.StatusAccepted {
		t.Fatalf("create %q: status %d, want 202 (body %s)", key, status, raw)
	}
	var c checkoutResponse
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatalf("create %q: decode: %v", key, err)
	}
	return c.ID
}

// TestHTTPCreateHappy posts a valid checkout and checks the 202, the Location
// header, and the body fields. A new checkout starts running with all steps
// pending and nothing produced yet, so the nullable fields are JSON null.
func TestHTTPCreateHappy(t *testing.T) {
	srv, _ := httpSetup(t)

	status, hdr, raw := httpDo(t, srv, http.MethodPost, "/v1/checkouts", "h-happy", httpValidBody)
	if status != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (body %s)", status, raw)
	}
	if ct := hdr.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", ct)
	}

	var c checkoutResponse
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatalf("decode: %v (body %s)", err, raw)
	}
	id, err := ParseCheckoutID(c.ID)
	if err != nil {
		t.Fatalf("body id %q does not parse: %v", c.ID, err)
	}
	if loc := hdr.Get("Location"); loc != "/v1/checkouts/"+id.String() {
		t.Fatalf("Location = %q, want /v1/checkouts/%s", loc, id)
	}

	// The request fields come back unchanged.
	if c.State != "running" {
		t.Fatalf("state = %q, want running", c.State)
	}
	if c.MemberID != "m1" || c.NDC != "00002-3228-30" || c.Quantity != 30 {
		t.Fatalf("member/ndc/quantity = %q/%q/%d, want m1/00002-3228-30/30", c.MemberID, c.NDC, c.Quantity)
	}
	if c.ServiceDate != "2024-05-01" || c.IngredientCostMinor != 2500 {
		t.Fatalf("service_date/cost = %q/%d, want 2024-05-01/2500", c.ServiceDate, c.IngredientCostMinor)
	}
	if c.Steps.Bill != "pending" || c.Steps.Authorize != "pending" || c.Steps.Capture != "pending" {
		t.Fatalf("steps = %+v, want all pending", c.Steps)
	}

	// Nothing has been produced yet, so these are JSON null, not zero values.
	var nullable map[string]json.RawMessage
	if err := json.Unmarshal(raw, &nullable); err != nil {
		t.Fatalf("decode map: %v", err)
	}
	for _, k := range []string{"claim_id", "payment_id", "patient_pay_minor", "failure_reason"} {
		if v, ok := nullable[k]; !ok || string(v) != "null" {
			t.Fatalf("%s = %s, want null", k, v)
		}
	}
	for _, k := range []string{"deadline_at", "created_at", "updated_at"} {
		// The value is a JSON string, so decode it to get the text, then parse it.
		var ts string
		if err := json.Unmarshal(nullable[k], &ts); err != nil {
			t.Fatalf("%s = %s is not a JSON string: %v", k, nullable[k], err)
		}
		if _, err := time.Parse(time.RFC3339, ts); err != nil {
			t.Fatalf("%s = %s is not RFC 3339: %v", k, ts, err)
		}
	}
	if c.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0", c.Attempts)
	}
}

// TestHTTPCreateReplay sends the same key twice with the same body. The second
// reply is 200, not 202, and names the same checkout, so a client retry does not
// start a second saga (S1).
func TestHTTPCreateReplay(t *testing.T) {
	srv, _ := httpSetup(t)

	s1, _, raw1 := httpDo(t, srv, http.MethodPost, "/v1/checkouts", "h-replay", httpValidBody)
	s2, _, raw2 := httpDo(t, srv, http.MethodPost, "/v1/checkouts", "h-replay", httpValidBody)
	if s1 != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", s1)
	}
	if s2 != http.StatusOK {
		t.Fatalf("replay status = %d, want 200", s2)
	}
	var c1, c2 checkoutResponse
	if err := json.Unmarshal(raw1, &c1); err != nil {
		t.Fatalf("decode first: %v", err)
	}
	if err := json.Unmarshal(raw2, &c2); err != nil {
		t.Fatalf("decode replay: %v", err)
	}
	if c1.ID != c2.ID {
		t.Fatalf("replay id = %s, want %s", c2.ID, c1.ID)
	}
}

// TestHTTPCreateKeyReused sends a key again with a different body. The key is
// bound to the first request's hash, so the reuse is refused with 422 and a
// stable code (ErrKeyReused).
func TestHTTPCreateKeyReused(t *testing.T) {
	srv, _ := httpSetup(t)

	if status, _, raw := httpDo(t, srv, http.MethodPost, "/v1/checkouts", "h-reuse", httpValidBody); status != http.StatusAccepted {
		t.Fatalf("setup status = %d, want 202 (body %s)", status, raw)
	}
	changed := strings.Replace(httpValidBody, `"ingredient_cost_minor":2500`, `"ingredient_cost_minor":2600`, 1)
	status, _, raw := httpDo(t, srv, http.MethodPost, "/v1/checkouts", "h-reuse", changed)
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422 (body %s)", status, raw)
	}
	if code := httpErrCode(t, raw); code != "idempotency_key_reused" {
		t.Fatalf("code = %q, want idempotency_key_reused", code)
	}
}

// TestHTTPCreateRejects checks each request shape the edge must refuse with a
// 400 and the invalid_request code. Every case uses its own key, so a case that
// wrongly succeeds cannot hide behind another case's row.
func TestHTTPCreateRejects(t *testing.T) {
	// Each body differs from httpValidBody by one thing, so each case fails for
	// exactly one reason.
	cases := []struct {
		name string
		key  string // empty means the Idempotency-Key header is not sent
		body string
	}{
		{name: "missing idempotency key", key: "", body: httpValidBody},
		{name: "blank idempotency key", key: "   ", body: httpValidBody},
		{name: "unknown field", key: "h-unknown", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":30,"service_date":"2024-05-01","ingredient_cost_minor":2500,"ndcc":"x"}`},
		{name: "float money", key: "h-float", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":30,"service_date":"2024-05-01","ingredient_cost_minor":10.5}`},
		{name: "float quantity", key: "h-float-qty", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":1.5,"service_date":"2024-05-01","ingredient_cost_minor":2500}`},
		{name: "bad date", key: "h-date", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":30,"service_date":"05/01/2024","ingredient_cost_minor":2500}`},
		{name: "impossible date", key: "h-date-feb", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":30,"service_date":"2024-02-30","ingredient_cost_minor":2500}`},
		{name: "datetime instead of date", key: "h-date-time", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":30,"service_date":"2024-05-01T00:00:00Z","ingredient_cost_minor":2500}`},
		{name: "zero quantity", key: "h-qty", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":0,"service_date":"2024-05-01","ingredient_cost_minor":2500}`},
		{name: "negative cost", key: "h-cost", body: `{"member_id":"m1","ndc":"00002-3228-30","quantity":30,"service_date":"2024-05-01","ingredient_cost_minor":-1}`},
		{name: "empty member", key: "h-member", body: `{"member_id":"","ndc":"00002-3228-30","quantity":30,"service_date":"2024-05-01","ingredient_cost_minor":2500}`},
		{name: "missing ndc", key: "h-ndc", body: `{"member_id":"m1","quantity":30,"service_date":"2024-05-01","ingredient_cost_minor":2500}`},
		{name: "malformed json", key: "h-json", body: `{"member_id":`},
		{name: "two json values", key: "h-two", body: httpValidBody + httpValidBody},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := httpSetup(t)
			status, _, raw := httpDo(t, srv, http.MethodPost, "/v1/checkouts", tc.key, tc.body)
			if status != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body %s)", status, raw)
			}
			if code := httpErrCode(t, raw); code != "invalid_request" {
				t.Fatalf("code = %q, want invalid_request", code)
			}
		})
	}
}

// TestHTTPCreateBodyTooLarge sends a body over the 1 MiB cap. The edge must stop
// reading and refuse it with 413, not 400, so the client knows to send less.
func TestHTTPCreateBodyTooLarge(t *testing.T) {
	srv, _ := httpSetup(t)

	big := `{"member_id":"` + strings.Repeat("a", maxBodyBytes+1) + `"}`
	status, _, raw := httpDo(t, srv, http.MethodPost, "/v1/checkouts", "h-big", big)
	if status != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413 (body %.80s)", status, raw)
	}
	if code := httpErrCode(t, raw); code != "body_too_large" {
		t.Fatalf("code = %q, want body_too_large", code)
	}
}

// TestHTTPGet creates a checkout and reads it back by id. The read must return
// the same id, state and request fields as the create.
func TestHTTPGet(t *testing.T) {
	srv, _ := httpSetup(t)
	id := httpCreate(t, srv, "h-get")

	status, _, raw := httpDo(t, srv, http.MethodGet, "/v1/checkouts/"+id, "", "")
	if status != http.StatusOK {
		t.Fatalf("GET status = %d, want 200 (body %s)", status, raw)
	}
	var c checkoutResponse
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if c.ID != id || c.State != "running" || c.IngredientCostMinor != 2500 {
		t.Fatalf("GET = id %s state %s cost %d, want %s running 2500", c.ID, c.State, c.IngredientCostMinor, id)
	}
}

// TestHTTPGetNotFound checks both 404 paths of GET: a malformed id and a
// well-formed id with no row. Both are 404 with the same code.
func TestHTTPGetNotFound(t *testing.T) {
	cases := []struct {
		name string
		id   func(t *testing.T) string
	}{
		{
			name: "malformed id",
			id:   func(t *testing.T) string { return "not-a-uuid" },
		},
		{
			name: "unknown id",
			id: func(t *testing.T) string {
				id, err := NewCheckoutID()
				if err != nil {
					t.Fatalf("NewCheckoutID: %v", err)
				}
				return id.String()
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := httpSetup(t)
			status, _, raw := httpDo(t, srv, http.MethodGet, "/v1/checkouts/"+tc.id(t), "", "")
			if status != http.StatusNotFound {
				t.Fatalf("status = %d, want 404 (body %s)", status, raw)
			}
			if code := httpErrCode(t, raw); code != "not_found" {
				t.Fatalf("code = %q, want not_found", code)
			}
		})
	}
}

// TestHTTPHealthz checks the liveness route answers 200 with the body "ok".
func TestHTTPHealthz(t *testing.T) {
	srv, _ := httpSetup(t)
	status, _, raw := httpDo(t, srv, http.MethodGet, "/healthz", "", "")
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	if string(raw) != "ok" {
		t.Fatalf("body = %q, want %q", raw, "ok")
	}
}

// TestHandlerWaitKicks checks the shutdown contract of the kicks: a kick runs
// under the bound context, cancelling that context ends it, WaitKicks waits
// for it, and no kick starts after WaitKicks.
func TestHandlerWaitKicks(t *testing.T) {
	started := make(chan struct{}, 2)
	var mu sync.Mutex
	finished := 0
	kick := func(ctx context.Context, _ CheckoutID) {
		started <- struct{}{}
		<-ctx.Done() // a kick stuck in a downstream call until shutdown
		mu.Lock()
		finished++
		mu.Unlock()
	}
	h := NewHandler(nil, kick, time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	h.BindKicks(ctx)

	id, err := NewCheckoutID()
	if err != nil {
		t.Fatal(err)
	}
	h.kickAsync(id)
	<-started

	cancel()
	h.WaitKicks()
	mu.Lock()
	if finished != 1 {
		t.Fatalf("finished kicks = %d, want 1 after WaitKicks", finished)
	}
	mu.Unlock()

	// After WaitKicks a new kick is dropped; the runner picks the checkout up.
	h.kickAsync(id)
	select {
	case <-started:
		t.Fatal("a kick started after WaitKicks")
	case <-time.After(50 * time.Millisecond):
	}
}
