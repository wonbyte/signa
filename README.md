# signa

A distributed pharmacy payment system in Go. Four services, one Postgres
database each, gRPC between them, HTTP/JSON at the edge, NATS JetStream for
events.

The rules the system must obey are written first as formal logic (TLA+) and
model checked. The code, the database constraints, and the tests all cite the
same rule IDs. See `spec/README.md` for the rules and `spec/` for the models.

| Service | Does | Port |
|---|---|---|
| payments | patient copay: authorize, capture, refund, void; hold expiry | gRPC :50051 |
| claims | NCPDP B1 bill, B2 reverse, E1 eligibility | gRPC :50052 |
| remittance | plan-side settlement; consumes claims events | gRPC :50053 |
| checkout | saga orchestrator; the HTTP/JSON edge | HTTP :8080 |

A checkout is a saga: bill the claim, authorize the patient's share, capture
it. If a step fails, the done steps are undone in reverse order (refund the
capture, void the hold, reverse the claim). Every write takes an idempotency key, so retries are safe.

## What you need

- Go 1.27.3 or later (`go.mod` pins it; the toolchain downloads it).
- Postgres 16 and NATS server 2.11 with JetStream, for the tests.
- Tools: `migrate` (golang-migrate CLI), `staticcheck`, `govulncheck`, `buf`,
  `protoc-gen-go`, `protoc-gen-go-grpc`. Install with `go install`; the
  exact commands are in `.github/workflows/ci.yml`.
- Java 11+ for `make spec/check` (TLC downloads on first use).
- For the local cluster: rootless Podman, minikube, kubectl, kustomize,
  kubeconform. See `deploy/README.md`.

## Run the tests

1. Create the four databases:

       for db in signa_payments signa_claims signa_checkout signa_remittance; do
         psql -U postgres -c "create database $db"
       done

2. Apply the migrations (one service at a time; the Makefile asks y/N):

       make db/migrations/up service=payments
       make db/migrations/up service=claims
       make db/migrations/up service=checkout
       make db/migrations/up service=remittance

   The DSNs default to `postgres://postgres@localhost:5432/signa_<svc>`.
   Override with `PAYMENTS_DB_DSN=...` and so on.

3. Start NATS with JetStream:

       nats-server -js

4. Point the tests at the databases and the broker:

       export SIGNA_TEST_PAYMENTS_DSN='postgres://postgres@localhost:5432/signa_payments?sslmode=disable'
       export SIGNA_TEST_CLAIMS_DSN='postgres://postgres@localhost:5432/signa_claims?sslmode=disable'
       export SIGNA_TEST_CHECKOUT_DSN='postgres://postgres@localhost:5432/signa_checkout?sslmode=disable'
       export SIGNA_TEST_REMITTANCE_DSN='postgres://postgres@localhost:5432/signa_remittance?sslmode=disable'
       export SIGNA_TEST_NATS_URL='nats://127.0.0.1:4222'

   Without these, the integration tests skip instead of failing.

5. Run:

       make test     # go test -race ./...
       make audit    # tidy, fmt, vet, staticcheck, govulncheck, test

The tests are integration tests on real Postgres and NATS. The checkout
package starts the real payments and claims servers in-process and checks
every database after a saga runs or compensates.

## Check the proofs

    make spec/check              # all five TLA+ models
    make spec/check/Payments     # one model, full TLC output

Each model is a small version of one service plus its failure modes: lost,
repeated, and reordered messages; crashes between steps; a slow request that
lands after the caller gave up. TLC tries every order of events and checks
the rules in all of them.

## Run the services on your machine

Each service is one binary with flags. All flags have an environment
variable fallback for the secrets (`<SERVICE>_DB_DSN`, `NATS_URL`).

    go run ./cmd/payments   -db-dsn "$SIGNA_TEST_PAYMENTS_DSN"   -nats-url nats://127.0.0.1:4222
    go run ./cmd/claims     -db-dsn "$SIGNA_TEST_CLAIMS_DSN"     -nats-url nats://127.0.0.1:4222
    go run ./cmd/remittance -db-dsn "$SIGNA_TEST_REMITTANCE_DSN" -nats-url nats://127.0.0.1:4222
    go run ./cmd/checkout   -db-dsn "$SIGNA_TEST_CHECKOUT_DSN"   -nats-url nats://127.0.0.1:4222 \
        -payments-addr localhost:50051 -claims-addr localhost:50052

Start claims before remittance: remittance consumes the `CLAIMS` stream that
claims creates. `-help` on any binary lists the flags. Tracing is off unless
`-otlp-endpoint` (or `OTEL_EXPORTER_OTLP_ENDPOINT`) points at a collector.

The claims service needs a member to bill. Insert one:

    psql signa_claims -c "insert into members (member_id, plan_id, active, copay_minor, coverage_start)
                          values ('member-1', 'plan-a', true, 1000, '2020-01-01')"

## Use the API

Start a checkout. The `Idempotency-Key` header is required. Money is integer
minor units (cents).

    curl -sS -X POST http://localhost:8080/v1/checkouts \
      -H 'Content-Type: application/json' \
      -H 'Idempotency-Key: 6f1d2c3e-0001-4a7b-9c10-000000000001' \
      -d '{"member_id":"member-1","ndc":"00777-3105-02","quantity":30,
           "service_date":"2026-10-24","ingredient_cost_minor":2500}'

The reply is `202 Accepted` with an `id`. The saga runs in the background.
Send the same key and body again and you get `200 OK` with the same checkout,
not a second charge. Read it:

    curl -sS http://localhost:8080/v1/checkouts/<id>

`state` ends as `done` (claim paid, 1000 captured from the patient, 1500 owed
by the plan) or `compensated` with a `failure_reason` such as
`member_not_found`, `duplicate_fill`, or `hold_expired`.

The gRPC services have reflection on, so `grpcurl` works:

    grpcurl -plaintext localhost:50051 list
    grpcurl -plaintext -d '{"payment_id":"<id>"}' localhost:50051 payments.v1.PaymentsService/GetPayment

## Run it on a local cluster

`deploy/README.md` walks through minikube on rootless Podman: build the
images, start the cluster, load, deploy, port-forward, and open Jaeger.

    make containers/build
    make minikube/up
    make minikube/load
    make minikube/deploy

## Run it on GCP

`deploy/terraform/README.md` is the cloud path: Terraform creates a GKE
Autopilot cluster, Cloud SQL PostgreSQL 16, Artifact Registry, and Workload
Identity Federation; a GitHub Actions workflow builds the images and deploys on
every push to `main`. Terraform runs from Cloud Shell:

    make tf/init
    make tf/apply
    make tf/output     # the three GitHub variables the deploy workflow needs

## Layout

    cmd/<service>            one main per service
    internal/<service>       service code and tests
    internal/idempotency     idempotency keys (S1), shared by every service
    internal/outbox          transactional outbox, inbox, JetStream sink (S5, S6, S6b)
    internal/telemetry       OpenTelemetry setup
    internal/health          loop heartbeats behind the liveness probes
    internal/uuid            UUID create, format, parse (shared by the id types)
    internal/dbtx            DBTX, the pgx surface shared by pool and tx
    internal/testdb          test database helper (advisory lock per service)
    internal/pb              generated gRPC code; do not edit
    proto/<service>/v1       protobuf definitions
    migrations/<service>     SQL migrations, golang-migrate layout
    spec/                    TLA+ models and the rule table
    deploy/                  Containerfile, kustomize (minikube and gke overlays),
                             Terraform for GCP
    .github/workflows/ci.yml the gate: format, vet, staticcheck, govulncheck,
                             tests, manifests, container builds, TLC

## Make targets

`make help` lists them. The ones you use most:

| Target | What |
|---|---|
| `test` | `go test -race ./...` |
| `audit` | the full local gate |
| `spec/check` | model check every TLA+ spec |
| `db/migrations/new name=x service=y` | new migration pair |
| `db/migrations/up service=y` | apply migrations |
| `proto/gen` | lint and regenerate gRPC code |
| `k8s/validate` | render and validate the manifests, no cluster needed |
| `containers/build`, `minikube/*` | local cluster |
| `tf/*`, `gke/*` | the GCP environment |

## Design rules in one place

`spec/README.md` has the rule table (S1 to S10, C1 to C4), the failure
model, the mutation tests that prove TLC catches a broken guard, and the
design facts the code must keep for the proofs to hold. Read it before
changing a write path.
