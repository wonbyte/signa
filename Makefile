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
SPECS = Payments Outbox Saga Expiry Remittance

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
