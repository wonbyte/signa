package outbox

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// errBroker is the error the fake sink returns when told to fail. It is a
// sentinel so the tests can check the error chain with errors.Is.
var errBroker = errors.New("test: broker refused the message")

// fakeSink is a Sink for tests. It records every successful delivery in order,
// and it can fail one Publish call on purpose. It is safe for concurrent use,
// because the concurrency test shares one sink between two publishers.
type fakeSink struct {
	// mu guards every field below.
	mu sync.Mutex

	// calls counts every Publish call, including the ones that failed.
	calls int

	// failCall is the 1-based number of the Publish call to fail. Zero means
	// no call fails.
	failCall int

	// delay is slept inside Publish. The concurrency test uses it to make two
	// publishers overlap in time, so SKIP LOCKED is actually exercised.
	delay time.Duration

	// delivered holds the successful deliveries, in the order the sink saw them.
	// A duplicate send appears twice.
	delivered []Event
}

// Publish records e as delivered, unless this is the call set to fail. A
// failed call returns errBroker and records nothing, which matches a broker
// that did not ack.
func (f *fakeSink) Publish(ctx context.Context, e Event) error {
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.failCall != 0 && f.calls == f.failCall {
		return errBroker
	}
	f.delivered = append(f.delivered, e)
	return nil
}

// setFailCall changes which Publish call fails. Zero turns failures off.
func (f *fakeSink) setFailCall(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failCall = n
}

// deliveredIDs returns the event ids of the successful deliveries, in order. It
// returns a copy, so the caller can read it while publishing continues.
func (f *fakeSink) deliveredIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := make([]string, 0, len(f.delivered))
	for _, e := range f.delivered {
		ids = append(ids, e.EventID)
	}
	return ids
}

// seedRows enqueues n committed events with payloads prefix-0..prefix-(n-1)
// and returns them in insert order. The ids in the result are the order the
// publisher must follow.
func seedRows(t *testing.T, pool *pgxpool.Pool, n int, prefix string) []Event {
	t.Helper()
	out := make([]Event, 0, n)
	for i := 0; i < n; i++ {
		e := mustEnqueueCommit(t, pool, Event{
			Topic:       "test.seed",
			AggregateID: fmt.Sprintf("agg-%d", i),
			Payload:     []byte(fmt.Sprintf("%s-%d", prefix, i)),
		})
		out = append(out, e)
	}
	return out
}

// publishedCount returns how many rows have published_at set.
func publishedCount(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE published_at IS NOT NULL`).Scan(&n); err != nil {
		t.Fatalf("count published: %v", err)
	}
	return n
}

// attemptsOf returns the attempts counter of the row with eventID.
func attemptsOf(t *testing.T, pool *pgxpool.Pool, eventID string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT attempts FROM outbox WHERE event_id = $1`, eventID).Scan(&n); err != nil {
		t.Fatalf("attempts of %s: %v", eventID, err)
	}
	return n
}

// isPublished reports whether the row with eventID has published_at set.
func isPublished(t *testing.T, pool *pgxpool.Pool, eventID string) bool {
	t.Helper()
	var ok bool
	if err := pool.QueryRow(context.Background(),
		`SELECT published_at IS NOT NULL FROM outbox WHERE event_id = $1`, eventID).Scan(&ok); err != nil {
		t.Fatalf("published flag of %s: %v", eventID, err)
	}
	return ok
}

// ids returns the event_id of each event, in the same order.
func ids(events []Event) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, e.EventID)
	}
	return out
}

// TestPublishOnceAllInOrder is case (a). Five committed rows fit in one batch
// of ten. All five are sent in id order and all are marked published.
func TestPublishOnceAllInOrder(t *testing.T) {
	pool := testPool(t)
	rows := seedRows(t, pool, 5, "a")
	sink := &fakeSink{}
	p := NewPublisher(pool, sink, 10, nil)

	n, err := p.PublishOnce(context.Background())
	if err != nil {
		t.Fatalf("PublishOnce: %v", err)
	}
	if n != 5 {
		t.Fatalf("PublishOnce returned %d, want 5", n)
	}
	if got, want := sink.deliveredIDs(), ids(rows); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivery order = %v, want %v", got, want)
	}
	if c := publishedCount(t, pool); c != 5 {
		t.Fatalf("published rows = %d, want 5", c)
	}
}

// TestPublishOnceStopsAtFirstFailure is case (b). The sink fails on the third
// send. The batch must stop there: rows 1 and 2 are published, row 3 keeps its
// attempt count, and rows 4 and 5 are not sent at all. Once the sink recovers,
// the next run sends 3, 4, 5 in order.
func TestPublishOnceStopsAtFirstFailure(t *testing.T) {
	pool := testPool(t)
	rows := seedRows(t, pool, 5, "b")
	sink := &fakeSink{failCall: 3}
	p := NewPublisher(pool, sink, 10, nil)
	ctx := context.Background()

	n, err := p.PublishOnce(ctx)
	if !errors.Is(err, errBroker) {
		t.Fatalf("PublishOnce error = %v, want wrapping errBroker", err)
	}
	if n != 2 {
		t.Fatalf("PublishOnce returned %d, want 2", n)
	}
	if got, want := sink.deliveredIDs(), ids(rows[:2]); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered before failure = %v, want %v", got, want)
	}
	if !isPublished(t, pool, rows[0].EventID) || !isPublished(t, pool, rows[1].EventID) {
		t.Fatal("rows 1 and 2 should be published")
	}
	if isPublished(t, pool, rows[2].EventID) {
		t.Fatal("row 3 should not be published after its failure")
	}
	if a := attemptsOf(t, pool, rows[2].EventID); a != 1 {
		t.Fatalf("attempts of row 3 = %d, want 1", a)
	}
	for _, r := range rows[3:] {
		if isPublished(t, pool, r.EventID) {
			t.Fatalf("row %s after the failure should not be published", r.EventID)
		}
		if a := attemptsOf(t, pool, r.EventID); a != 0 {
			t.Fatalf("attempts of row %s after the failure = %d, want 0", r.EventID, a)
		}
	}

	// The sink recovers. The retry must send 3, 4, 5 in order, after 1 and 2
	// have already gone out once.
	sink.setFailCall(0)
	n, err = p.PublishOnce(ctx)
	if err != nil {
		t.Fatalf("second PublishOnce: %v", err)
	}
	if n != 3 {
		t.Fatalf("second PublishOnce returned %d, want 3", n)
	}
	if got, want := sink.deliveredIDs(), ids(rows); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivery order after retry = %v, want %v", got, want)
	}
	if c := publishedCount(t, pool); c != 5 {
		t.Fatalf("published rows after retry = %d, want 5", c)
	}
}

// TestPublishOnceIdempotentWhenDrained is the first half of case (c). Once every
// row is published, another run sends nothing and each event is delivered
// exactly once.
func TestPublishOnceIdempotentWhenDrained(t *testing.T) {
	pool := testPool(t)
	rows := seedRows(t, pool, 3, "c")
	sink := &fakeSink{}
	p := NewPublisher(pool, sink, 10, nil)
	ctx := context.Background()

	if n, err := p.PublishOnce(ctx); err != nil || n != 3 {
		t.Fatalf("first PublishOnce = (%d, %v), want (3, nil)", n, err)
	}
	n, err := p.PublishOnce(ctx)
	if err != nil {
		t.Fatalf("second PublishOnce: %v", err)
	}
	if n != 0 {
		t.Fatalf("second PublishOnce returned %d, want 0", n)
	}
	if got, want := sink.deliveredIDs(), ids(rows); !reflect.DeepEqual(got, want) {
		t.Fatalf("deliveries = %v, want each event once in order %v", got, want)
	}
}

// TestRepublishAfterCrashIsAtLeastOnce is the second half of case (c). It
// simulates a publisher that crashed after the broker acked but before the mark
// committed. The row is set back to unpublished, so the sink sees a duplicate.
// The consumer then applies the event through MarkApplied, and the effect runs
// once. This is the S6b end to end.
func TestRepublishAfterCrashIsAtLeastOnce(t *testing.T) {
	pool := testPool(t)
	rows := seedRows(t, pool, 3, "crash")
	sink := &fakeSink{}
	p := NewPublisher(pool, sink, 10, nil)
	ctx := context.Background()

	if n, err := p.PublishOnce(ctx); err != nil || n != 3 {
		t.Fatalf("first PublishOnce = (%d, %v), want (3, nil)", n, err)
	}

	// Simulate the crash window: the broker has event 2, but its row was not
	// marked. outbox is not the ledger, so this UPDATE is allowed.
	dup := rows[1]
	if _, err := pool.Exec(ctx,
		`UPDATE outbox SET published_at = NULL WHERE event_id = $1`, dup.EventID); err != nil {
		t.Fatalf("reset published_at: %v", err)
	}

	n, err := p.PublishOnce(ctx)
	if err != nil {
		t.Fatalf("PublishOnce after reset: %v", err)
	}
	if n != 1 {
		t.Fatalf("PublishOnce after reset returned %d, want 1", n)
	}

	// The sink saw event 2 twice. Four deliveries in total, and the duplicate is
	// the second copy of dup.
	want := []string{rows[0].EventID, rows[1].EventID, rows[2].EventID, dup.EventID}
	if got := sink.deliveredIDs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("deliveries = %v, want %v", got, want)
	}

	// The consumer receives every delivery and calls MarkApplied for it, each in
	// its own transaction, the way the consumer loop does. The effect runs when
	// MarkApplied returns true. For the duplicate, the first call returns true
	// and the second returns false, so the effect runs once (S6b).
	effects := map[string]int{}
	var dupResults []bool
	for _, e := range sink.delivered {
		applied, err := applyDelivery(ctx, pool, "test-consumer", e)
		if err != nil {
			t.Fatalf("applyDelivery %s: %v", e.EventID, err)
		}
		if applied {
			effects[e.EventID]++
		}
		if e.EventID == dup.EventID {
			dupResults = append(dupResults, applied)
		}
	}
	if !reflect.DeepEqual(dupResults, []bool{true, false}) {
		t.Fatalf("MarkApplied results for the duplicate = %v, want [true false]", dupResults)
	}
	if effects[dup.EventID] != 1 {
		t.Fatalf("effect ran %d times for the duplicate event, want 1 (S6b)", effects[dup.EventID])
	}
}

// applyDelivery is the consumer step for one delivered event. It opens a
// transaction, calls MarkApplied, and commits. It returns whether the effect
// should run. The effect itself is not modelled here. The inbox row and the
// effect commit together in production (design fact 4).
func applyDelivery(ctx context.Context, pool *pgxpool.Pool, consumer string, e Event) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("test: begin consumer tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	applied, err := MarkApplied(ctx, tx, consumer, e.EventID)
	if err != nil {
		return false, fmt.Errorf("test: mark applied: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("test: commit consumer tx: %w", err)
	}
	return applied, nil
}

// TestConcurrentPublishersSplitRows is case (d). Two publishers share one pool
// and run PublishOnce at the same time with batch 3 over six rows. SKIP LOCKED
// must split the rows between them. Every row is published once, with no
// duplicate. The sink's delay makes the two runs overlap, so the lock is
// actually contended.
func TestConcurrentPublishersSplitRows(t *testing.T) {
	pool := testPool(t)
	rows := seedRows(t, pool, 6, "d")
	sink := &fakeSink{delay: 20 * time.Millisecond}
	p1 := NewPublisher(pool, sink, 3, nil)
	p2 := NewPublisher(pool, sink, 3, nil)

	var (
		wg     sync.WaitGroup
		n1, n2 int
		err1   error
		err2   error
		start  = make(chan struct{})
		ctx    = context.Background()
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		n1, err1 = p1.PublishOnce(ctx)
	}()
	go func() {
		defer wg.Done()
		<-start
		n2, err2 = p2.PublishOnce(ctx)
	}()
	close(start)
	wg.Wait()

	if err1 != nil || err2 != nil {
		t.Fatalf("PublishOnce errors: %v, %v", err1, err2)
	}
	if n1+n2 != 6 {
		t.Fatalf("published by both = %d + %d = %d, want 6", n1, n2, n1+n2)
	}
	if c := publishedCount(t, pool); c != 6 {
		t.Fatalf("published rows = %d, want 6", c)
	}
	got := sink.deliveredIDs()
	if len(got) != 6 {
		t.Fatalf("deliveries = %d, want 6", len(got))
	}
	seen := map[string]bool{}
	for _, id := range got {
		if seen[id] {
			t.Fatalf("event %s published twice (SKIP LOCKED broken)", id)
		}
		seen[id] = true
	}
	for _, r := range rows {
		if !seen[r.EventID] {
			t.Fatalf("event %s was never published", r.EventID)
		}
	}
}

// TestRunPublishesUntilCancelled is case (e). A row enqueued before Run starts
// is published by the loop, and cancelling the context stops Run with
// context.Canceled. Run is started with a 20ms interval. The test waits for the
// row to be published, then cancels.
func TestRunPublishesUntilCancelled(t *testing.T) {
	pool := testPool(t)
	rows := seedRows(t, pool, 1, "e")
	sink := &fakeSink{}
	p := NewPublisher(pool, sink, 10, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- p.Run(ctx, 20*time.Millisecond) }()

	// Wait for the loop to publish the row. Polling is bounded, so a stuck loop
	// fails the test instead of hanging it.
	deadline := time.Now().Add(5 * time.Second)
	for !isPublished(t, pool, rows[0].EventID) {
		if time.Now().After(deadline) {
			cancel()
			<-errc
			t.Fatal("Run did not publish the row within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	err := <-errc
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
	if got := sink.deliveredIDs(); !reflect.DeepEqual(got, ids(rows)) {
		t.Fatalf("deliveries = %v, want %v", got, ids(rows))
	}
}

// TestRunRejectsNonPositiveInterval checks that a zero or negative interval is
// refused. A ticker cannot be built from it, and a loop with no wait would spin.
func TestRunRejectsNonPositiveInterval(t *testing.T) {
	pool := testPool(t)
	p := NewPublisher(pool, &fakeSink{}, 10, nil)
	for _, d := range []time.Duration{0, -time.Second} {
		if err := p.Run(context.Background(), d); err == nil {
			t.Fatalf("Run(%s) returned nil error, want an error", d)
		}
	}
}
