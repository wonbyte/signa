# Cloud deployment: GKE Autopilot on GCP

This creates the cloud environment for signa and wires GitHub Actions to
deploy into it:

| Piece | What | File |
|---|---|---|
| VPC + private service access | a small network; Cloud SQL gets a private IP in it | `network.tf` |
| GKE Autopilot cluster `signa` | runs the four services, NATS, the collector, Jaeger | `gke.tf` |
| Cloud SQL PostgreSQL 16 `signa-pg` | four databases, one per service; private IP only | `sql.tf` |
| Secret Manager `signa-db-password` | the database password; the deploy workflow copies it into the cluster | `sql.tf` |
| Artifact Registry `signa` | the image repository | `registry.tf` |
| Service accounts + Workload Identity Federation | pods and GitHub Actions authenticate without key files | `iam.tf` |

Terraform runs as you, from Cloud Shell. The deploy workflow
(`.github/workflows/deploy.yml`) never runs Terraform; it only pushes images and
applies `deploy/k8s/overlays/gke`.

Nothing here has been applied yet. The steps below are the first run.

## Cost

Rough monthly cost while it runs: the Autopilot cluster fee (one cluster per
billing account is covered by the free tier credit), the db-f1-micro Cloud SQL
instance (about 10 USD), and the pods (a few USD). Run `make tf/destroy` when
you are done; it deletes everything, including the database.

## One-time setup (about 30 minutes, most of it waiting)

Everything runs in Cloud Shell: console.cloud.google.com, then the terminal
icon at the top right. Cloud Shell already has gcloud, terraform, make, kubectl,
git, and psql.

1. Select the project and turn on the two APIs Terraform needs before it can
   turn on the rest:

       gcloud config set project signa-512617
       gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com

2. Create the state bucket. Versioning keeps old state files, which is the
   undo button if a state write goes wrong.

       gcloud storage buckets create gs://signa-512617-tfstate \
         --location=us-central1 --uniform-bucket-level-access
       gcloud storage buckets update gs://signa-512617-tfstate --versioning

3. Get the code. The deploy workflow runs on pushes to `main`, so first merge
   the work branch into `main` (on GitHub, or locally with `git merge`). Then,
   in Cloud Shell:

       git clone https://github.com/wonbyte/ideal-enigma.git
       cd ideal-enigma

   If `main` is not merged yet, add `git checkout claude/spec-layer-1` after
   the `cd`; Terraform works from any branch that has `deploy/terraform`.

4. Create the environment. The first apply takes 15 to 25 minutes; the cluster
   and the database instance are the slow parts. Answer `y` to the Makefile
   prompt and `yes` to Terraform.

       make tf/init
       make tf/plan
       make tf/apply

   If apply stops with a permission or "API not enabled" error, wait a minute
   and run `make tf/apply` again; new API activations can take a moment to
   propagate.

5. Print the outputs:

       make tf/output

   Copy these three into GitHub: repository page -> Settings -> Secrets and
   variables -> Actions -> Variables tab -> New repository variable. Create
   one variable per output, with the output name as the variable name:

   | Variable | Value |
   |---|---|
   | `GCP_PROJECT_ID` | `signa-512617` |
   | `GCP_WIF_PROVIDER` | the `projects/<number>/locations/global/workloadIdentityPools/github/providers/github` string |
   | `GCP_DEPLOYER_SA` | `signa-deployer@signa-512617.iam.gserviceaccount.com` |

   They are variables, not secrets: none of them is sensitive.

6. Deploy. The workflow runs on every push to `main` and on demand. To run it
   on demand: repository page -> Actions -> deploy -> Run workflow, and pick
   the branch that has the code. IAM changes can take up to five minutes to
   take effect, so a run that fails with a token exchange error right after
   `terraform apply` can simply be re-run.

   The first run takes about 10 minutes: four image builds, then the pods
   start. Each pod runs the migrations in an init container before the
   service starts.

## Use it

Point kubectl at the cluster:

    make gke/credentials
    kubectl -n signa get pods

Every pod should show `2/2` ready (service plus the proxy sidecar).

The database needs a member before a claim can be billed. The instance has no
public IP, but the Cloud SQL Auth Proxy inside any service pod listens on
localhost, and `kubectl port-forward` reaches a pod's localhost:

    kubectl -n signa port-forward deployment/claims 5433:5432 &
    PGPASSWORD="$(gcloud secrets versions access latest --secret=signa-db-password)" \
      psql -h 127.0.0.1 -p 5433 -U signa signa_claims -c \
      "insert into members (member_id, plan_id, active, copay_minor, coverage_start)
       values ('member-1', 'plan-a', true, 1000, '2020-01-01')"
    kill %1

Reach the checkout API and Jaeger the same way:

    make gke/forward

Then, in a second Cloud Shell tab:

    curl -sS -X POST http://localhost:8080/v1/checkouts \
      -H 'Content-Type: application/json' \
      -H 'Idempotency-Key: 6f1d2c3e-0001-4a7b-9c10-000000000001' \
      -d '{"member_id":"member-1","ndc":"00777-3105-02","quantity":30,
           "service_date":"2026-10-24","ingredient_cost_minor":2500}'

Cloud Shell's Web Preview button (top right of the terminal) opens port 8080
or 16686 in the browser; use 16686 for Jaeger.

The services are not exposed on the internet. Nothing in the overlay creates
an external load balancer or an Ingress. That is deliberate for a demo of a
payment API with no authentication in front of it.

## Change something

- Code: push to `main` (or run the workflow). Images are tagged with the
  commit sha, and `kubectl rollout status` waits for the new pods.
- Infrastructure: edit the `.tf` files, then `make tf/plan` and `make tf/apply`.
  CI runs `terraform fmt -check` and `terraform validate` on every push.
- A new migration file must also be listed in `deploy/k8s/base/kustomization.yaml`
  (kustomize does not glob). CI's `make k8s/validate` renders both overlays.

## Tear down

    make tf/destroy

Deletes the cluster, the database (and its backups), the registry and its
images, the secret, and the service accounts. The state bucket and the enabled
APIs stay. Cloud SQL refuses to reuse the instance name for about a week; to
recreate sooner, set `sql_instance_name` to a new value and change the
connection name in `deploy/k8s/overlays/gke/*.yaml` to match.

## How the pieces fit

- **Workload Identity Federation (GitHub -> GCP)**: GitHub signs a token for
  each workflow run that says which repository it came from. The pool provider
  in `iam.tf` accepts that token only if the repository is
  `wonbyte/ideal-enigma`, and the IAM binding lets such a run act as
  `signa-deployer`. The workflow gets a one-hour token; no key file exists.
- **Workload Identity Federation for GKE (pod -> GCP)**: the pods run as the
  Kubernetes ServiceAccount `signa-app`, which is bound to the Google service
  account `signa-app`. The Cloud SQL Auth Proxy sidecar uses that identity to
  open the tunnel to the database. Again no key file.
- **Database password**: generated by Terraform, stored in Secret Manager, read
  by the deploy workflow into the Kubernetes Secret `signa-db`. Pods never see
  the Secret Manager API. Why a password and not IAM database users: on
  PostgreSQL 15 and later an IAM user cannot create tables in the public schema
  without a GRANT run by hand, and nothing in this pipeline can reach the
  private instance to run it.
- **Migrations**: unchanged from the local setup. The `migrate` init container
  runs them against localhost:5432, which is the proxy. The proxy is a native
  sidecar (an init container with `restartPolicy: Always`), so it starts before
  `migrate` and keeps running next to the service.
