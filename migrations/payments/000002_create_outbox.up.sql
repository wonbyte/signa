-- Transactional outbox and inbox for the payments service.
-- See spec/Outbox.tla and spec/README.md (S5, S6, S6b).

-- S5: an event row is written in the SAME transaction as the business
-- change it describes. If the change rolls back, so does the event. The
-- publisher only ever reads committed rows, so nothing reaches the broker
-- that did not happen.
CREATE TABLE outbox (
    id            bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- event_id is the stable identity of the event. It travels with the
    -- message (Nats-Msg-Id header) so consumers can dedupe (S6b).
    event_id      uuid        NOT NULL UNIQUE,
    -- topic is the NATS subject, for example payments.payment.captured.
    topic         text        NOT NULL,
    -- aggregate_id is the business id the event is about (payment id).
    aggregate_id  text        NOT NULL,
    payload       bytea       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    -- NULL until the broker acked the message. Rows are never deleted by
    -- the publisher; a retention job can prune old published rows later.
    published_at  timestamptz,
    attempts      int         NOT NULL DEFAULT 0
);

-- The publisher scans only unpublished rows in insert order (S6).
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

-- S6b: consumer side. The effect of an event and this row are written in
-- one transaction. A duplicate delivery hits the primary key and is skipped.
-- The key includes the consumer name, so two consumers in the same
-- database can each apply the same event once.
CREATE TABLE inbox (
    event_id    uuid        NOT NULL,
    consumer    text        NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, consumer)
);
