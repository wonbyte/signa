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
# a minikube cluster that runs on rootless Podman. The steps are in
# deploy/README.md.
#
# minikube docs (https://minikube.sigs.k8s.io/docs/drivers/podman/):
#   - Rootless Podman is opt-in: `minikube config set rootless true`. Without
#     it minikube runs Podman with sudo.
#   - With rootless Podman the recommended runtime is containerd, and the
#     host needs cgroup v2 with delegation (same as rootless Docker).
#   - The podman driver is marked experimental.
#
# DEPLOY_SERVICES is the list of cmd/<name> packages that have an image.
# MINIKUBE_PROFILE names the cluster; minikube also writes a kubectl context
# with that name when the cluster starts.
DEPLOY_SERVICES = payments claims checkout remittance
MINIKUBE_PROFILE = signa
MINIKUBE = minikube -p $(MINIKUBE_PROFILE)

# IMAGE_DIR holds the image archives that minikube/load writes before importing
# them. It lives under bin/, which is git-ignored, so archives are never committed.
IMAGE_DIR = bin/images

## containers/build: build the four service images with podman (see deploy/README.md)
.PHONY: containers/build
containers/build:
	@for svc in $(DEPLOY_SERVICES); do \
		echo "Building $$svc..."; \
		podman build -f deploy/containers/Containerfile --build-arg SERVICE=$$svc -t docker.io/signa/$$svc:dev . || exit 1; \
	done

## minikube/up: start the minikube cluster on rootless podman with containerd
# `config set rootless true` is global minikube config, not per profile, and is
# idempotent. containerd is the runtime the docs recommend for rootless Podman
# (cri-o is recommended only for rootful). The sizes are enough for the stack
# plus the collector and Jaeger; raise them if pods are evicted.
.PHONY: minikube/up
minikube/up:
	minikube config set rootless true
	$(MINIKUBE) start --driver=podman --container-runtime=containerd --cpus=4 --memory=6g

## minikube/load: copy the built images into the minikube node (podman save, then minikube image load)
# `minikube image load` reads a local daemon with --daemon, which means Docker.
# With Podman the reliable path is an archive: `minikube image load file.tar`
# (the docs list ARCHIVE as an accepted input). The tag is the full docker.io
# name that containers/build set, so it matches what the pods ask for (a bare
# signa/<svc>:dev means docker.io/signa/<svc>:dev to containerd).
.PHONY: minikube/load
minikube/load:
	@mkdir -p $(IMAGE_DIR)
	@for svc in $(DEPLOY_SERVICES); do \
		echo "Loading $$svc..."; \
		podman save --format docker-archive -o $(IMAGE_DIR)/$$svc.tar docker.io/signa/$$svc:dev || exit 1; \
		$(MINIKUBE) image load $(IMAGE_DIR)/$$svc.tar || exit 1; \
	done

## minikube/deploy: render the minikube overlay with kustomize and apply it to the cluster
# --load-restrictor LoadRestrictionsNone lets the base read ../../../migrations.
# That is why "kubectl apply -k" is not used here: it cannot pass this flag.
# kubectl uses the context minikube wrote at start (the profile name).
.PHONY: minikube/deploy
minikube/deploy:
	kustomize build --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/minikube | kubectl --context $(MINIKUBE_PROFILE) apply -f -

## minikube/url: print the host URLs of the checkout API and the Jaeger UI
# `minikube service --url` prints http://<node ip>:<nodeport>. With rootless
# Podman the node IP is often not reachable from the host (rootless networks
# are not routed); then use `kubectl port-forward` as deploy/README.md shows.
.PHONY: minikube/url
minikube/url:
	$(MINIKUBE) service checkout-nodeport -n signa --url
	$(MINIKUBE) service jaeger-ui-nodeport -n signa --url

## minikube/down: delete the minikube cluster and everything in it
.PHONY: minikube/down
minikube/down:
	$(MINIKUBE) delete

## k8s/validate: render every overlay and check it with kustomize and kubeconform (no cluster needed)
# Needs no cluster, but kubeconform fetches Kubernetes schemas over the network
# on first use. Each render goes to bin/k8s/<overlay>.yaml first, so a kustomize
# failure stops the target before kubeconform runs. Plain sh has no pipefail, so
# a pipe would hide that failure. -strict rejects unknown fields. The Kubernetes
# version is pinned so the result does not change when kubeconform updates; 1.33
# is the first version where init containers with restartPolicy (the Cloud SQL
# Auth Proxy sidecar in the gke overlay) are generally available.
K8S_OVERLAYS = minikube gke

.PHONY: k8s/validate
k8s/validate: k8s/migrations
	@mkdir -p bin/k8s
	@for o in $(K8S_OVERLAYS); do \
		echo "=== $$o"; \
		kustomize build --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/$$o > bin/k8s/$$o.yaml || exit 1; \
		kubeconform -strict -summary -kubernetes-version 1.33.0 bin/k8s/$$o.yaml || exit 1; \
	done

## k8s/migrations: fail if a file under migrations/ is not listed in the base kustomization
# kustomize does not glob, so each migration file is listed by hand in
# deploy/k8s/base/kustomization.yaml. A file that is missing there renders
# fine and passes kubeconform, but the cluster never applies it. This check
# catches that on every CI run.
.PHONY: k8s/migrations
k8s/migrations:
	@missing=0; \
	for f in migrations/*/*.sql; do \
		grep -q "../../../$$f" deploy/k8s/base/kustomization.yaml || { echo "not in deploy/k8s/base/kustomization.yaml: $$f"; missing=1; }; \
	done; \
	exit $$missing

# ==================================================================================== #
# CLOUD (GCP)
# ==================================================================================== #

# Terraform for the GCP environment (GKE Autopilot, Cloud SQL, Artifact
# Registry, Workload Identity Federation). It runs as you, from Cloud Shell or a
# machine with gcloud auth; the deploy workflow never runs Terraform. The
# one-time steps (state bucket, GitHub variables) are in deploy/terraform/README.md.
TF_DIR = deploy/terraform
TF = terraform -chdir=$(TF_DIR)

## tf/init: download providers and connect to the state bucket
.PHONY: tf/init
tf/init:
	$(TF) init -input=false

## tf/fmt: format and validate the Terraform files (no cloud access needed after tf/init)
.PHONY: tf/fmt
tf/fmt:
	terraform fmt -recursive $(TF_DIR)
	$(TF) validate

## tf/plan: show what apply would change
.PHONY: tf/plan
tf/plan:
	$(TF) plan -input=false

## tf/apply: create or update the cloud environment (15 to 25 minutes the first time)
.PHONY: tf/apply
tf/apply: confirm
	$(TF) apply -input=false

## tf/output: print the outputs, including the three GitHub repository variables
.PHONY: tf/output
tf/output:
	$(TF) output

## tf/destroy: delete the whole cloud environment, including the database
.PHONY: tf/destroy
tf/destroy: confirm
	$(TF) destroy -input=false

## gke/credentials: point kubectl at the GKE cluster
.PHONY: gke/credentials
gke/credentials:
	gcloud container clusters get-credentials signa --region us-central1 --project signa-512617

## gke/forward: port-forward the checkout API (8080) and Jaeger UI (16686) from the cluster to this machine
.PHONY: gke/forward
gke/forward:
	kubectl -n signa port-forward service/checkout 8080:8080 & \
	kubectl -n signa port-forward service/jaeger 16686:16686 & \
	wait
