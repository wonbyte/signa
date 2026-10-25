package outbox

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// aggregateHeader is the NATS header that carries the business id on every
// message. A consumer can route or log by aggregate without decoding the
// payload. The dedupe header Nats-Msg-Id is not set here; WithMsgID sets it.
const aggregateHeader = "Signa-Aggregate-Id"

// JetStreamSink publishes outbox events to NATS JetStream. It is the broker
// implementation of Sink.
//
// The sink does not create or configure streams. The stream that matches the
// event topics is set up by the deployment, so a publish cannot silently create
// a stream with the wrong retention or duplicate window.
type JetStreamSink struct {
	// js is the JetStream context used for synchronous publishes.
	js jetstream.JetStream
}

// NewJetStreamSink returns a sink that publishes through js. js must be
// created from a live connection, for example with jetstream.New(nc).
func NewJetStreamSink(js jetstream.JetStream) *JetStreamSink {
	return &JetStreamSink{js: js}
}

// Publish sends e to JetStream and returns nil only after the server has
// acked it. That is the synchronous contract the publisher relies on (S6).
// The publisher marks a row published only after this returns nil.
//
// The event id is sent as the Nats-Msg-Id header, through jetstream.WithMsgID.
// JetStream keeps the ids of recent messages for the stream's duplicate
// window, and it drops a second message that has the same id. So when the
// publisher crashes after the ack and before the mark, the re-send is
// dropped by the broker. The consumer's inbox is the second guard, for
// duplicates that fall outside the window (S6b).
func (s *JetStreamSink) Publish(ctx context.Context, e Event) error {
	msg := &nats.Msg{
		Subject: e.Topic,
		Data:    e.Payload,
		Header:  nats.Header{},
	}
	// The aggregate id is a header, not part of the payload, so routing and logs
	// can read it without decoding the body. An empty id is not sent.
	if e.AggregateID != "" {
		msg.Header.Set(aggregateHeader, e.AggregateID)
	}

	// PublishMsg waits for the server's PubAck, so a nil error means the message
	// is stored in the stream. It is not a fire-and-forget publish.
	if _, err := s.js.PublishMsg(ctx, msg, jetstream.WithMsgID(e.EventID)); err != nil {
		return fmt.Errorf("outbox.JetStreamSink.Publish: event %s on %s: %w", e.EventID, e.Topic, err)
	}
	return nil
}
