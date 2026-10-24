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

# ==================================================================================== #
# DEPLOY
# ==================================================================================== #

# Local deployment: the four service images are built with Podman and loaded into
# a kind cluster that also runs on rootless Podman. The steps are in
# deploy/README.md. Each kind command sets KIND_EXPERIMENTAL_PROVIDER=podman on
# its own line, so kind uses Podman and no other target sees the variable.
#
# DEPLOY_SERVICES is the list of cmd/<name> packages that have an image.
# KIND_CLUSTER is the kind cluster name, which is also the kubectl context name
# (kind-signa) that kind writes when the cluster is created.
DEPLOY_SERVICES = payments claims checkout remittance
KIND_CLUSTER = signa

# IMAGE_DIR holds the image archives that kind/load writes before importing them.
# It lives under bin/, which is git-ignored, so archives are never committed.
IMAGE_DIR = bin/images

## containers/build: build the four service images with podman (see deploy/README.md)
.PHONY: containers/build
containers/build:
	@for svc in $(DEPLOY_SERVICES); do \
		echo "Building $$svc..."; \
		podman build -f deploy/containers/Containerfile --build-arg SERVICE=$$svc -t docker.io/signa/$$svc:dev . || exit 1; \
	done

## kind/up: create the kind cluster on podman from deploy/kind/kind-config.yaml
.PHONY: kind/up
kind/up:
	KIND_EXPERIMENTAL_PROVIDER=podman kind create cluster --name $(KIND_CLUSTER) --config deploy/kind/kind-config.yaml

## kind/load: copy the built images into the kind node (podman save, then kind load image-archive)
# kind load docker-image does not work with podman, so the images go through a
# tar archive. image-archive takes a file path, which is the documented form for
# podman. A pipe from /dev/stdin is avoided because kind opens the path itself.
#
# The archive is saved in docker-archive format, which is what the kind node's
# containerd imports most reliably. The tag is the full docker.io name that
# containers/build set, so it matches the image name the pods ask for (a bare
# signa/<svc>:dev means docker.io/signa/<svc>:dev to containerd).
.PHONY: kind/load
kind/load:
	@mkdir -p $(IMAGE_DIR)
	@for svc in $(DEPLOY_SERVICES); do \
		echo "Loading $$svc..."; \
		podman save --format docker-archive -o $(IMAGE_DIR)/$$svc.tar docker.io/signa/$$svc:dev || exit 1; \
		KIND_EXPERIMENTAL_PROVIDER=podman kind load image-archive $(IMAGE_DIR)/$$svc.tar --name $(KIND_CLUSTER) || exit 1; \
	done

## kind/deploy: render the kind overlay with kustomize and apply it to the cluster
# --load-restrictor LoadRestrictionsNone lets the base read ../../../migrations.
# That is why "kubectl apply -k" is not used here: it cannot pass this flag.
# kustomize is the one tool this target needs besides kubectl.
.PHONY: kind/deploy
kind/deploy:
	kustomize build --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/kind | kubectl apply -f -

## kind/down: delete the kind cluster and everything in it
.PHONY: kind/down
kind/down:
	KIND_EXPERIMENTAL_PROVIDER=podman kind delete cluster --name $(KIND_CLUSTER)

## k8s/validate: render the kind overlay and check it with kustomize and kubeconform (no cluster needed)
# Needs no cluster, but kubeconform fetches Kubernetes schemas over the network
# on first use. The render goes to bin/k8s/rendered.yaml first, so a kustomize
# failure stops the target before kubeconform runs. Plain sh has no pipefail, so
# a pipe would hide that failure. -strict rejects unknown fields. The Kubernetes
# version is pinned so the result does not change when kubeconform updates.
.PHONY: k8s/validate
k8s/validate:
	@mkdir -p bin/k8s
	kustomize build --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/kind > bin/k8s/rendered.yaml
	kubeconform -strict -summary -kubernetes-version 1.31.0 bin/k8s/rendered.yaml
