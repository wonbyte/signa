# Local deployment: kind on rootless Podman

This runs the whole signa stack on your machine: Postgres, NATS, the OpenTelemetry
collector, Jaeger, and the four services (payments, claims, remittance, checkout).
It uses a kind cluster. kind runs Kubernetes inside a container, and here that
container is started by rootless Podman, so no root access and no Docker daemon
are needed.

Local only. Postgres accepts connections without a password. Do not use this
setup anywhere but your machine. The cloud setup uses Cloud SQL with IAM.

## What you need

- Rootless Podman, working on your machine (`podman info` runs and shows
  `rootless: true`).
- kind (https://kind.sigs.k8s.io). The Makefile calls `kind`.
- kubectl.
- kustomize (5.x). The Makefile calls it.
- kubeconform, only for `make k8s/validate`.
- make, and the Go toolchain if you want to run the tests.

kind needs Podman's network and cgroup setup. If `kind create cluster` fails,
check `podman info` for rootless cgroup v2, and the kind docs for "Podman".

## Steps

Run every command from the repository root.

1. Check the manifests (no cluster needed):

       make k8s/validate

   This renders the kind overlay with kustomize and checks it with kubeconform.

2. Build the four images with Podman:

       make containers/build

   Each image is built from `deploy/containers/Containerfile` with the service
   name passed as `--build-arg SERVICE=...`. The images are tagged
   `docker.io/signa/<service>:dev`. The full name is on purpose: it is the name
   kind's containerd uses for `signa/<service>:dev`, so the pods find the images.

3. Create the cluster:

       make kind/up

   This runs `kind create cluster` with `KIND_EXPERIMENTAL_PROVIDER=podman`, which
   tells kind to use Podman instead of Docker. The cluster is named `signa`, and
   its config maps host ports 8080 and 16686 to the cluster.

4. Load the images into the cluster:

       make kind/load

   The cluster cannot see images in your Podman store, so each image is saved to
   a tar file under `bin/images/` and loaded into the cluster with
   `kind load image-archive`. Run this again after every `make containers/build`.

5. Deploy:

       make kind/deploy

   This renders `deploy/k8s/overlays/kind` with kustomize and applies it with
   kubectl. The build uses `--load-restrictor LoadRestrictionsNone` because the
   migration files live at the repository root and kustomize would otherwise
   refuse to read them. For the same reason `kubectl apply -k` is not used here.

6. Watch it start:

       kubectl -n signa get pods -w

   Each service pod has two init containers, `wait-deps` and `migrate`. The
   first waits until Postgres and NATS accept connections. The second applies the
   database migrations. Both are safe to repeat: when the schema is current,
   `migrate up` does nothing. A pod in `Init:` state is waiting for one of these,
   not broken. `kubectl -n signa logs <pod> -c migrate` shows what it did.

## Use the checkout API

The checkout API is on http://localhost:8080 (NodePort 30080 in the cluster).

Each POST needs an `Idempotency-Key` header. If the same key is sent again with
the same body, the server returns the existing checkout instead of starting a new
one. That is how a client retries after a timeout without charging twice.

    curl -sS -X POST http://localhost:8080/v1/checkouts \
      -H 'Content-Type: application/json' \
      -H 'Idempotency-Key: 6f1d2c3e-0001-4a7b-9c10-000000000001' \
      -d '{
            "member_id": "member-1",
            "ndc": "00777-3105-02",
            "quantity": 30,
            "service_date": "2026-10-24",
            "ingredient_cost_minor": 12345
          }'

The response is `202 Accepted` with the checkout's `id` and `state`. Sending the same
key and body again returns `200 OK` with the same checkout. The saga runs
in the background. Read the checkout with its id:

    curl -sS http://localhost:8080/v1/checkouts/<id>

Money is in minor units (cents), as integers. Do not send decimals.

Health check: `curl -sS http://localhost:8080/healthz`.

Note: whether the claim is approved depends on the claims data, so a checkout can
end in a failed or compensated state for a member that claims does not know.
That is the saga working, not a deployment fault.

## Open the Jaeger UI

Open http://localhost:16686 in a browser. Pick a service (payments, claims,
checkout, remittance) in the Service box, then Find Traces. The services send
traces to the OpenTelemetry collector, and the collector sends them to Jaeger.

If the NodePort mapping is not working, port-forward instead:

    kubectl -n signa port-forward svc/jaeger 16686:16686
    kubectl -n signa port-forward svc/checkout 8080:8080

## Useful commands

    kubectl -n signa get pods                  # state of every pod
    kubectl -n signa logs deploy/payments      # the payments service log (JSON)
    kubectl -n signa describe pod <pod>        # events, for pods that do not start

## Tear down

    make kind/down

This deletes the cluster and everything in it, including the Postgres and NATS
volumes. The next `make kind/up` starts from an empty database.

Changing the database creation script or the migrations for an existing cluster:
the Postgres init script runs only on an empty data directory, so the database
volume must be recreated (`make kind/down` then `make kind/up`). Migrations are
applied on each pod start, so a new migration file needs only a redeploy.

## Files

- `deploy/containers/Containerfile`: one build file for all four services.
- `.containerignore` (repository root): keeps the build context small.
- `deploy/kind/kind-config.yaml`: the kind cluster and its port mappings.
- `deploy/k8s/base/`: the manifests. Postgres, NATS, the collector, Jaeger, and
  the four services.
- `deploy/k8s/overlays/kind/`: the local overlay. It sets the image names and tags.
- `migrations/`: the SQL files. The base embeds them in ConfigMaps.
