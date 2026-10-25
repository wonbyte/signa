# Identity.
#
# Two Google service accounts (GSAs) and no key files anywhere:
#
#   signa-app       the runtime identity of the pods. Reached through Workload
#                   Identity Federation for GKE: the Kubernetes ServiceAccount
#                   signa/signa-app is allowed to act as it.
#   signa-deployer  the identity GitHub Actions assumes through Workload
#                   Identity Federation: GitHub's OIDC token for a workflow run
#                   in var.github_repository is exchanged for a short-lived
#                   token as this account.
#
# Each account has only the roles its job needs. Terraform itself is not run
# by either of them; it runs as you, from Cloud Shell (see README.md).

# ---- runtime identity -------------------------------------------------------

resource "google_service_account" "app" {
  account_id   = "signa-app"
  display_name = "signa services (runtime)"

  depends_on = [google_project_service.apis]
}

# cloudsql.client: open connections through the Auth Proxy.
# cloudtrace.agent: not used yet (traces stay in the in-cluster Jaeger), but
# it is the one role the OpenTelemetry collector needs to export to Cloud
# Trace, so a later switch is a config change only.
resource "google_project_iam_member" "app_roles" {
  for_each = toset([
    "roles/cloudsql.client",
    "roles/cloudtrace.agent",
  ])

  project = var.project_id
  role    = each.value
  member  = google_service_account.app.member
}

# The binding that makes Workload Identity work: the Kubernetes ServiceAccount
# "signa-app" in namespace "signa" may impersonate the GSA. The member format
# is fixed by GKE: serviceAccount:<project>.svc.id.goog[<namespace>/<ksa>].
resource "google_service_account_iam_member" "app_workload_identity" {
  service_account_id = google_service_account.app.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[signa/signa-app]"
}

# ---- deployer identity (GitHub Actions) ------------------------------------

resource "google_service_account" "deployer" {
  account_id   = "signa-deployer"
  display_name = "signa deploy workflow (GitHub Actions)"

  depends_on = [google_project_service.apis]
}

# artifactregistry.writer: push images.
# container.developer: get cluster credentials and apply manifests.
resource "google_project_iam_member" "deployer_roles" {
  for_each = toset([
    "roles/artifactregistry.writer",
    "roles/container.developer",
  ])

  project = var.project_id
  role    = each.value
  member  = google_service_account.deployer.member
}

# Read the database password, and only that secret, to build the Kubernetes
# Secret during deploy.
resource "google_secret_manager_secret_iam_member" "deployer_db_password" {
  secret_id = google_secret_manager_secret.db_password.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.deployer.member
}

# Workload Identity Federation pool and the GitHub OIDC provider.
#
# attribute_condition is the gate: only tokens whose "repository" claim is
# this repository are accepted at all. The IAM binding below narrows it again
# to the same repository, so a second repository added to the condition later
# still gets nothing until it is also bound.
resource "google_iam_workload_identity_pool" "github" {
  workload_identity_pool_id = "github"
  display_name              = "GitHub Actions"

  depends_on = [google_project_service.apis]
}

resource "google_iam_workload_identity_pool_provider" "github" {
  workload_identity_pool_id          = google_iam_workload_identity_pool.github.workload_identity_pool_id
  workload_identity_pool_provider_id = "github"
  display_name                       = "GitHub OIDC"

  attribute_mapping = {
    "google.subject"       = "assertion.sub"
    "attribute.actor"      = "assertion.actor"
    "attribute.repository" = "assertion.repository"
  }

  attribute_condition = "assertion.repository == \"${var.github_repository}\""

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

# Let workflow runs from the repository impersonate the deployer account.
# principalSet selects every identity in the pool with that repository
# attribute, whatever the branch or actor.
resource "google_service_account_iam_member" "deployer_workload_identity" {
  service_account_id = google_service_account.deployer.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/${google_iam_workload_identity_pool.github.name}/attribute.repository/${var.github_repository}"
}
