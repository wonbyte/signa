package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// natsEnv names the environment variable that holds the NATS URL for these
// tests. When it is unset the tests skip, so `go test ./...` stays green on a
// machine with no broker.
const natsEnv = "SIGNA_TEST_NATS_URL"

// dedupeWindow is the duplicate window the test stream uses. Two minutes is the
// JetStream default, written out so the test states the value it relies on.
const dedupeWindow = 2 * time.Minute

// connectJetStream connects to the test NATS server and returns a JetStream
// context and a stream name unique to this test. The stream is created with
// subjects test.> and deleted when the test ends. The sink never creates
// streams itself, so the test does it.
func connectJetStream(t *testing.T) (jetstream.JetStream, string) {
	t.Helper()
	url := os.Getenv(natsEnv)
	if url == "" {
		t.Skipf("set %s to run this test", natsEnv)
	}

	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect to NATS at %s: %v", url, err)
	}
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}

	// A random suffix keeps parallel or repeated runs from sharing a stream.
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	name := "SIGNA_TEST_" + hex.EncodeToString(b[:])

	ctx := context.Background()
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       name,
		Subjects:   []string{"test.>"},
		Storage:    jetstream.MemoryStorage,
		Duplicates: dedupeWindow,
	})
	if err != nil {
		t.Fatalf("create stream %s: %v", name, err)
	}
	t.Cleanup(func() {
		// Cleanup runs after the test. Use a fresh context, because the test's
		// context is not used past this point.
		_ = js.DeleteStream(context.Background(), name)
	})
	return js, name
}

// TestJetStreamSinkDedupesResend checks S6b at the broker. Three events are
// published, then the first one is published again with the same EventID. The
// stream must hold three messages, not four. Each message keeps its subject,
// payload, and aggregate header, in publish order.
func TestJetStreamSinkDedupesResend(t *testing.T) {
	js, name := connectJetStream(t)
	ctx := context.Background()
	sink := NewJetStreamSink(js)

	events := []Event{
		{EventID: mustNewID(t), Topic: "test.a", AggregateID: "agg-1", Payload: []byte(`{"n":1}`)},
		{EventID: mustNewID(t), Topic: "test.b", AggregateID: "agg-2", Payload: []byte(`{"n":2}`)},
		{EventID: mustNewID(t), Topic: "test.c", AggregateID: "agg-3", Payload: []byte(`{"n":3}`)},
	}
	for _, e := range events {
		if err := sink.Publish(ctx, e); err != nil {
			t.Fatalf("publish %s: %v", e.EventID, err)
		}
	}

	// The crash case: the publisher acked event 1, then crashed before the mark,
	// and sends it again. The broker must drop this copy by Nats-Msg-Id.
	if err := sink.Publish(ctx, events[0]); err != nil {
		t.Fatalf("re-send %s: %v", events[0].EventID, err)
	}

	stream, err := js.Stream(ctx, name)
	if err != nil {
		t.Fatalf("stream lookup: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if info.State.Msgs != 3 {
		t.Fatalf("stream holds %d messages, want 3 (re-send must be deduped)", info.State.Msgs)
	}

	// Read the stream back through a durable consumer. The consumer must return
	// exactly the three originals in order, and nothing after them.
	cons, err := js.CreateOrUpdateConsumer(ctx, name, jetstream.ConsumerConfig{
		Durable:       "outbox_test",
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	batch, err := cons.Fetch(3, jetstream.FetchMaxWait(5*time.Second))
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	var got []jetstream.Msg
	for msg := range batch.Messages() {
		got = append(got, msg)
		if err := msg.Ack(); err != nil {
			t.Fatalf("ack: %v", err)
		}
	}
	if err := batch.Error(); err != nil {
		t.Fatalf("batch error: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("fetched %d messages, want 3", len(got))
	}
	for i, e := range events {
		if got[i].Subject() != e.Topic {
			t.Errorf("message %d subject = %q, want %q", i, got[i].Subject(), e.Topic)
		}
		if string(got[i].Data()) != string(e.Payload) {
			t.Errorf("message %d payload = %q, want %q", i, got[i].Data(), e.Payload)
		}
		if agg := got[i].Headers().Get("Signa-Aggregate-Id"); agg != e.AggregateID {
			t.Errorf("message %d aggregate header = %q, want %q", i, agg, e.AggregateID)
		}
		if id := got[i].Headers().Get("Nats-Msg-Id"); id != e.EventID {
			t.Errorf("message %d Nats-Msg-Id = %q, want %q", i, id, e.EventID)
		}
	}

	// A further fetch must come back empty. A fourth message would mean the
	// re-send got through.
	extra, err := cons.Fetch(1, jetstream.FetchMaxWait(500*time.Millisecond))
	if err != nil {
		t.Fatalf("second fetch: %v", err)
	}
	n := 0
	for range extra.Messages() {
		n++
	}
	if n != 0 {
		t.Fatalf("second fetch returned %d messages, want 0 (duplicate got through)", n)
	}
}

// TestJetStreamSinkFailsWithoutStream checks the sync contract. A publish whose
// subject no stream binds must return an error, because the broker never acks
// it. The publisher then keeps the row unpublished. A nil return here would
// mark the event published when nothing stored it, which is a loss (S6).
func TestJetStreamSinkFailsWithoutStream(t *testing.T) {
	js, _ := connectJetStream(t)
	sink := NewJetStreamSink(js)
	err := sink.Publish(context.Background(), Event{
		EventID: mustNewID(t),
		Topic:   "nobody.listens",
		Payload: []byte("x"),
	})
	if err == nil {
		t.Fatal("Publish to an unbound subject returned nil, want an error")
	}
}

// mustNewID returns a fresh event id or fails the test. The tests use it to
// build events without repeating the error check.
func mustNewID(t *testing.T) string {
	t.Helper()
	id, err := newEventID()
	if err != nil {
		t.Fatalf("newEventID: %v", err)
	}
	return id
}
