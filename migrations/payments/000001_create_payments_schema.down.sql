DROP TRIGGER IF EXISTS ledger_entries_balanced_trg ON ledger_entries;
DROP FUNCTION IF EXISTS ledger_entries_balanced();
DROP TRIGGER IF EXISTS ledger_entries_append_only_trg ON ledger_entries;
DROP FUNCTION IF EXISTS ledger_entries_append_only();
DROP TABLE IF EXISTS ledger_entries;
DROP TABLE IF EXISTS payments;
DROP TABLE IF EXISTS idempotency_keys;
