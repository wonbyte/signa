-- Runs once, the first time the Postgres container starts with an empty data
-- directory. The official postgres image runs every *.sql file in
-- /docker-entrypoint-initdb.d as the superuser.
--
-- One database per service. Each service keeps its own schema_migrations table
-- and its own tables, so the four services never share schema objects. This
-- matches the migrations/<service> layout and the CI job that creates
-- signa_<service> databases.
--
-- The script does not run again on later starts. If it changes, the data
-- directory on the PVC has to be deleted (or the databases created by hand).
CREATE DATABASE signa_payments;
CREATE DATABASE signa_claims;
CREATE DATABASE signa_checkout;
CREATE DATABASE signa_remittance;
