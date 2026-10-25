-- S9: a pending hold past expires_at is eventually expired.
--
-- The first schema indexed only status = 'authorized' rows, so the sweeper
-- never saw a payment that was partly captured (status captured) or
-- refunded (status refunded) while part of its hold was still open. That
-- open part stayed on hold forever. The sweeper now expires the remaining
-- hold of ANY payment, whatever the status, as long as something is still
-- on hold: authorized - captured - released > 0, which is written below as
-- captured + released < authorized.
--
-- The predicate here must stay the exact text of the WHERE clause in
-- selectExpirableSQL (internal/payments/sweeper.go). Postgres uses a partial
-- index only when it can prove the query's WHERE implies the index
-- predicate, and the simplest proof is the same expression.
--
-- A plain DROP + CREATE is used (not CONCURRENTLY) because golang-migrate
-- runs each file in a transaction, and CREATE INDEX CONCURRENTLY cannot run
-- inside one.
DROP INDEX IF EXISTS payments_expires_at_idx;

CREATE INDEX payments_expires_at_idx ON payments (expires_at)
    WHERE captured + released < authorized;
