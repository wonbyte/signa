-- Remittance service schema. See spec/Remittance.tla and spec/README.md
-- (S2, S10, S10b). The service learns about claims from the claims
-- events (claims.claim.paid / reversed) and records what the plan pays.

CREATE TABLE idempotency_keys (
    key           text        PRIMARY KEY,
    request_hash  bytea       NOT NULL,
    status        text        NOT NULL CHECK (status IN ('in_progress', 'ok', 'rejected')),
    response      bytea,
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL
);
CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);

-- One row per claim the plan owes money on. billed_minor is the plan's
-- share (plan_paid of the claims service), the "billed" of Remittance.tla.
-- The row is a projection of claims events; it is upserted by the consumer
-- and may arrive out of order, so updates are guarded by the event's
-- status (a reversed claim never goes back to billed).
CREATE TABLE remit_claims (
    claim_id          uuid        PRIMARY KEY,
    member_id         text        NOT NULL,
    service_date      date        NOT NULL,
    status            text        NOT NULL CHECK (status IN ('billed', 'reversed')),
    billed_minor      bigint      NOT NULL CHECK (billed_minor >= 0),
    last_event_id     uuid        NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX remit_claims_reversed_idx ON remit_claims (claim_id) WHERE status = 'reversed';

-- Append-only settlement lines (S2). Positive = the plan paid; negative =
-- an adjustment that takes money back after a reversal (S10b). txn_id is
-- the idempotency key of the remit, or 'adjust:<claim_id>' for the job.
CREATE TABLE remit_lines (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    claim_id    uuid        NOT NULL REFERENCES remit_claims (claim_id),
    txn_id      text        NOT NULL,
    amount      bigint      NOT NULL CHECK (amount <> 0),
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX remit_lines_claim_id_idx ON remit_lines (claim_id);

-- S2: no UPDATE or DELETE on settlement lines.
CREATE FUNCTION remit_lines_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'remit_lines is append-only (S2): % not allowed', TG_OP
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$;
CREATE TRIGGER remit_lines_append_only_trg
    BEFORE UPDATE OR DELETE ON remit_lines
    FOR EACH ROW EXECUTE FUNCTION remit_lines_append_only();

-- S10: 0 <= settled <= billed at commit. Deferred so a transaction can add
-- more than one line and be judged on the total.
CREATE FUNCTION remit_lines_bounded() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    settled bigint;
    billed  bigint;
BEGIN
    SELECT COALESCE(SUM(amount), 0) INTO settled FROM remit_lines WHERE claim_id = NEW.claim_id;
    SELECT billed_minor INTO billed FROM remit_claims WHERE claim_id = NEW.claim_id;
    IF settled < 0 OR settled > billed THEN
        RAISE EXCEPTION 'claim % settled % outside [0, %] (S10)', NEW.claim_id, settled, billed
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER remit_lines_bounded_trg
    AFTER INSERT ON remit_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION remit_lines_bounded();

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
