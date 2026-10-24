-- Claims service schema. Rule IDs refer to spec/README.md and spec/Claims.tla.

-- S1: same shape as the payments service. Each service database has its
-- own copy, so internal/idempotency works unchanged.
CREATE TABLE idempotency_keys (
    key           text        PRIMARY KEY,
    request_hash  bytea       NOT NULL,
    status        text        NOT NULL CHECK (status IN ('in_progress', 'ok', 'rejected')),
    response      bytea,
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL
);
CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);

-- Members and their coverage. E1 eligibility reads this table. A member is
-- covered on a date when active and the date falls inside
-- [coverage_start, coverage_end]. A NULL coverage_end means open ended.
CREATE TABLE members (
    member_id       text    PRIMARY KEY,
    plan_id         text    NOT NULL,
    active          boolean NOT NULL DEFAULT true,
    copay_minor     bigint  NOT NULL CHECK (copay_minor >= 0),
    coverage_start  date    NOT NULL,
    coverage_end    date,
    CONSTRAINT members_coverage_chk CHECK (coverage_end IS NULL OR coverage_end >= coverage_start)
);

-- One row per B1. A B2 flips the row to reversed. The row is the current
-- state; the adjudication numbers are fixed at bill time and zeroed on
-- reversal (C3). Amounts are integer minor units.
CREATE TABLE claims (
    id                     uuid        PRIMARY KEY,
    member_id              text        NOT NULL REFERENCES members (member_id),
    ndc                    text        NOT NULL,
    quantity               integer     NOT NULL CHECK (quantity > 0),
    service_date           date        NOT NULL,
    ingredient_cost_minor  bigint      NOT NULL CHECK (ingredient_cost_minor > 0),
    status                 text        NOT NULL CHECK (status IN ('paid', 'rejected', 'reversed')),
    reject_reason          text,
    patient_pay_minor      bigint      NOT NULL DEFAULT 0 CHECK (patient_pay_minor >= 0),
    plan_paid_minor        bigint      NOT NULL DEFAULT 0 CHECK (plan_paid_minor >= 0),
    -- bill_key and reverse_key are the idempotency keys of the B1 and B2
    -- that produced this state. They tie the row to the audit trail.
    bill_key               text        NOT NULL,
    reverse_key            text,
    submitted_at           timestamptz NOT NULL DEFAULT now(),
    reversed_at            timestamptz,
    -- C1: a paid claim splits the cost exactly.
    CONSTRAINT claims_split_chk CHECK (
        status <> 'paid' OR patient_pay_minor + plan_paid_minor = ingredient_cost_minor),
    -- C3: anything not paid owes nothing.
    CONSTRAINT claims_unpaid_zero_chk CHECK (
        status = 'paid' OR (patient_pay_minor = 0 AND plan_paid_minor = 0)),
    CONSTRAINT claims_reversed_chk CHECK (
        (status = 'reversed') = (reversed_at IS NOT NULL AND reverse_key IS NOT NULL)),
    CONSTRAINT claims_rejected_chk CHECK (
        (status = 'rejected') = (reject_reason IS NOT NULL))
);

-- C4: one paid claim per fill. A second B1 for the same member, drug and
-- date while the first is paid is a duplicate. The partial index lets a
-- reversed or rejected fill be billed again.
CREATE UNIQUE INDEX claims_one_paid_per_fill_idx
    ON claims (member_id, ndc, service_date) WHERE status = 'paid';

CREATE INDEX claims_member_id_idx ON claims (member_id);

-- Transactional outbox and inbox (S5, S6, S6b). Same shape as payments.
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
