DROP TABLE IF EXISTS inbox;
DROP TABLE IF EXISTS outbox;
DROP TRIGGER IF EXISTS remit_lines_bounded_trg ON remit_lines;
DROP FUNCTION IF EXISTS remit_lines_bounded();
DROP TRIGGER IF EXISTS remit_lines_append_only_trg ON remit_lines;
DROP FUNCTION IF EXISTS remit_lines_append_only();
DROP TABLE IF EXISTS remit_lines;
DROP TABLE IF EXISTS remit_claims;
DROP TABLE IF EXISTS idempotency_keys;
