-- Checkout saga schema. See spec/Saga.tla and spec/README.md (S7, S8).
--
-- One row per checkout. The row IS the saga: the orchestrator reads it back
-- after a crash and continues from the step records. The step columns are
-- the `rec` function of Saga.tla; the remote services hold `svc`.

CREATE TABLE checkouts (
    id                     uuid        PRIMARY KEY,
    -- Client idempotency key for POST /v1/checkouts. A repeat POST with the
    -- same key returns this row instead of starting a second saga (S1).
    idempotency_key        text        NOT NULL UNIQUE,
    request_hash           bytea       NOT NULL,

    member_id              text        NOT NULL,
    ndc                    text        NOT NULL,
    quantity               integer     NOT NULL CHECK (quantity > 0),
    service_date           date        NOT NULL,
    ingredient_cost_minor  bigint      NOT NULL CHECK (ingredient_cost_minor > 0),

    -- Saga state (Saga.tla: saga).
    state                  text        NOT NULL CHECK (state IN ('running', 'done', 'compensating', 'compensated')),

    -- Step records (Saga.tla: rec[i]). Forward order: bill, authorize, capture.
    bill_step              text        NOT NULL DEFAULT 'pending' CHECK (bill_step IN ('pending', 'done', 'failed', 'undone')),
    authorize_step         text        NOT NULL DEFAULT 'pending' CHECK (authorize_step IN ('pending', 'done', 'failed', 'undone')),
    capture_step           text        NOT NULL DEFAULT 'pending' CHECK (capture_step IN ('pending', 'done', 'failed', 'undone')),

    -- What the steps produced. NULL until the step is done.
    claim_id               uuid,
    patient_pay_minor      bigint      CHECK (patient_pay_minor IS NULL OR patient_pay_minor >= 0),
    payment_id             uuid,

    -- Why the saga compensated, for the client. NULL while running or done.
    failure_reason         text,

    -- Scheduling. attempts counts runner passes; next_attempt_at is the
    -- backoff; deadline_at is the Timeout of Saga.tla: a saga still running
    -- past it is compensated.
    attempts               integer     NOT NULL DEFAULT 0,
    next_attempt_at        timestamptz NOT NULL DEFAULT now(),
    deadline_at            timestamptz NOT NULL,

    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),

    -- S8 at the record level: a finished saga has every step settled.
    CONSTRAINT checkouts_done_chk CHECK (
        state <> 'done' OR (bill_step = 'done' AND authorize_step = 'done' AND capture_step = 'done')),
    CONSTRAINT checkouts_compensated_chk CHECK (
        state <> 'compensated' OR (bill_step = 'undone' AND authorize_step = 'undone' AND capture_step = 'undone')),
    CONSTRAINT checkouts_failure_chk CHECK (
        (state IN ('compensating', 'compensated')) = (failure_reason IS NOT NULL))
);

-- The runner picks work from here (FOR UPDATE SKIP LOCKED).
CREATE INDEX checkouts_runnable_idx ON checkouts (next_attempt_at)
    WHERE state IN ('running', 'compensating');

-- Transactional outbox and inbox (S5, S6, S6b).
CREATE TABLE outbox (
    id            bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      uuid        NOT NULL UNIQUE,
    topic         text        NOT NULL,
    aggregate_id  text        NOT NULL,
    payload       bytea       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz,
    attempts      int         NOT NULL DEFAULT 0
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE inbox (
    event_id    uuid        NOT NULL,
    consumer    text        NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, consumer)
);
