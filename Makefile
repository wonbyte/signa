# ==================================================================================== #
# HELPERS
# ==================================================================================== #

## help: print this help message
.PHONY: help
help:
	@echo 'Usage:'
	@sed -n 's/^##//p' ${MAKEFILE_LIST} | column -t -s ':' |  sed -e 's/^/ /'

.PHONY: confirm
confirm:
	@echo -n 'Are you sure? [y/N] ' && read ans && [ $${ans:-N} = y ]

# ==================================================================================== #
# SPEC
# ==================================================================================== #

# TLC is the TLA+ model checker. It runs on Java. The jar is downloaded on
# first use into bin/, which is not committed.
TLA_JAR = $(CURDIR)/bin/tla2tools.jar
TLA_URL = https://github.com/tlaplus/tlaplus/releases/latest/download/tla2tools.jar
TLC = java -XX:+UseParallelGC -cp $(TLA_JAR) tlc2.TLC -workers auto -deadlock
SPECS = Payments Outbox Saga Claims Remittance

$(TLA_JAR):
	@mkdir -p bin
	curl -sSL -o $(TLA_JAR) $(TLA_URL)

## spec/check: run TLC on every spec in spec/; fails if any spec fails
.PHONY: spec/check
spec/check: $(TLA_JAR)
	@fail=0; \
	for m in $(SPECS); do \
		echo "=== $$m"; \
		out=$$(cd spec && $(TLC) $$m.tla 2>&1); \
		echo "$$out" | grep -E "Error|violated|No error has been found|states generated"; \
		echo "$$out" | grep -q "No error has been found" || fail=1; \
	done; \
	exit $$fail

## spec/check/%: run TLC on one spec, e.g. make spec/check/Saga
.PHONY: spec/check/%
spec/check/%: $(TLA_JAR)
	cd spec && $(TLC) $*.tla

## spec/clean: remove TLC output directories
.PHONY: spec/clean
spec/clean:
	rm -rf spec/states

# ==================================================================================== #
# DATABASE
# ==================================================================================== #

# Local Postgres for tests. Override on the command line or in the environment.
# Example: make db/migrations/up service=payments
PAYMENTS_DB_DSN ?= postgres://postgres@localhost:5432/signa_payments?sslmode=disable
CLAIMS_DB_DSN ?= postgres://postgres@localhost:5432/signa_claims?sslmode=disable
CHECKOUT_DB_DSN ?= postgres://postgres@localhost:5432/signa_checkout?sslmode=disable
REMITTANCE_DB_DSN ?= postgres://postgres@localhost:5432/signa_remittance?sslmode=disable
service ?= payments

## db/migrations/new name=$1 service=$2: create a new migration pair
.PHONY: db/migrations/new
db/migrations/new:
	@echo 'Creating migration files for ${name} in migrations/${service}...'
	migrate create -seq -ext sql -dir ./migrations/${service} ${name}

## db/migrations/up service=$1: apply all up migrations
.PHONY: db/migrations/up
db/migrations/up: confirm
	@echo 'Running up migrations for ${service}...'
	migrate -path ./migrations/${service} -database "$($(shell echo ${service} | tr a-z A-Z)_DB_DSN)" up

## db/migrations/down service=$1: roll back one migration
.PHONY: db/migrations/down
db/migrations/down: confirm
	migrate -path ./migrations/${service} -database "$($(shell echo ${service} | tr a-z A-Z)_DB_DSN)" down 1

# ==================================================================================== #
# QUALITY CONTROL
# ==================================================================================== #

## audit: tidy, format, vet, staticcheck, govulncheck, test
.PHONY: audit
audit:
	@echo 'Tidying and verifying module dependencies...'
	go mod tidy
	go mod verify
	@echo 'Formatting code...'
	go fmt ./...
	@echo 'Vetting code...'
	go vet ./...
	staticcheck ./...
	govulncheck ./...
	@echo 'Running tests...'
	go test -race -vet=off ./...

## test: run tests with the race detector
.PHONY: test
test:
	go test -race ./...

# ==================================================================================== #
# PROTO
# ==================================================================================== #

## proto/gen: lint and generate Go code from proto/ into internal/pb
.PHONY: proto/gen
proto/gen:
	buf lint
	buf generate
