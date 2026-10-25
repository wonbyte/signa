-- Payments service schema.
-- Rule IDs (see spec/README.md) are named next to the constraint that
-- enforces them. The Go code enforces the same rules; the database is the
-- last line of defense.

-- S1: one row per idempotency key. The UNIQUE primary key makes a second
-- insert of the same key fail, so two concurrent requests cannot both run
-- the work. The stored response is replayed to retries.
CREATE TABLE idempotency_keys (
    key           text        PRIMARY KEY,
    request_hash  bytea       NOT NULL,
    status        text        NOT NULL CHECK (status IN ('in_progress', 'ok', 'rejected')),
    response      bytea,
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL
);

-- Sweeper (S9) deletes old keys by expires_at.
CREATE INDEX idempotency_keys_expires_at_idx ON idempotency_keys (expires_at);

-- One payment = one patient copay. Amounts are integer minor units (cents).
-- authorized/captured/refunded are a projection of ledger_entries (S3b);
-- the CHECKs below are S4 and S9b.
CREATE TABLE payments (
    id           uuid        PRIMARY KEY,
    status       text        NOT NULL CHECK (status IN ('authorized', 'captured', 'refunded', 'expired', 'voided')),
    authorized   bigint      NOT NULL CHECK (authorized >= 0),
    captured     bigint      NOT NULL DEFAULT 0 CHECK (captured >= 0),
    refunded     bigint      NOT NULL DEFAULT 0 CHECK (refunded >= 0),
    -- released is hold money given back to the patient when the hold
    -- expires (S9) or is voided. The hold balance is
    -- authorized - captured - released.
    released     bigint      NOT NULL DEFAULT 0 CHECK (released >= 0),
    expires_at   timestamptz NOT NULL,
    captured_at  timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    -- S4: money flows in order.
    CONSTRAINT payments_order_chk CHECK (captured <= authorized AND refunded <= captured),
    -- A hold cannot be both captured and released beyond what was authorized.
    CONSTRAINT payments_hold_chk CHECK (captured + released <= authorized),
    -- S9b: a capture never lands after the hold expired.
    CONSTRAINT payments_capture_in_time_chk CHECK (captured_at IS NULL OR captured_at <= expires_at)
);

-- Sweeper (S9) finds pending holds past expires_at.
CREATE INDEX payments_expires_at_idx ON payments (expires_at) WHERE status = 'authorized';

-- Double-entry ledger. Each business transaction (txn_id = the idempotency
-- key) writes two or more rows that sum to zero (S3).
CREATE TABLE ledger_entries (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id  uuid        NOT NULL REFERENCES payments (id),
    txn_id      text        NOT NULL,
    account     text        NOT NULL CHECK (account IN ('patient', 'hold', 'pharmacy')),
    amount      bigint      NOT NULL CHECK (amount <> 0),
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX ledger_entries_payment_id_idx ON ledger_entries (payment_id);
CREATE INDEX ledger_entries_txn_id_idx ON ledger_entries (txn_id);

-- S2: append-only. Any UPDATE or DELETE on the ledger raises an error, no
-- matter which role runs it. A REVOKE would depend on the connecting role;
-- a trigger does not.
CREATE FUNCTION ledger_entries_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only (S2): % not allowed', TG_OP
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$;

CREATE TRIGGER ledger_entries_append_only_trg
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_entries_append_only();

-- S3: every txn nets to zero at commit time. A CONSTRAINT TRIGGER that is
-- DEFERRABLE INITIALLY DEFERRED runs once per inserted row at COMMIT, after
-- all rows of the txn are in. So a txn can insert its rows one by one and
-- the check still sees the whole set.
CREATE FUNCTION ledger_entries_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    total bigint;
BEGIN
    SELECT COALESCE(SUM(amount), 0) INTO total
      FROM ledger_entries
     WHERE txn_id = NEW.txn_id;
    IF total <> 0 THEN
        RAISE EXCEPTION 'ledger txn % does not balance (S3): sum = %', NEW.txn_id, total
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER ledger_entries_balanced_trg
    AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_entries_balanced();
