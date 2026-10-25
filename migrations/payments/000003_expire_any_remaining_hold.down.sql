-- Restore the first schema's partial index, which covered only authorized
-- holds (see 000001_create_payments_schema.up.sql).
DROP INDEX IF EXISTS payments_expires_at_idx;

CREATE INDEX payments_expires_at_idx ON payments (expires_at)
    WHERE status = 'authorized';
