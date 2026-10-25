# APIs the rest of this configuration needs. Enabling an API is a project-level
# switch; it is idempotent and costs nothing by itself.
#
# disable_on_destroy = false: "terraform destroy" removes the resources but
# leaves the APIs on. Turning an API off can delete resources that other
# tooling created, and it makes the next apply slower for no gain.
#
# Every other resource depends on this set (see depends_on in each file), so
# the first apply does not race the API activation. Two of them must already be
# on before the first plan, because Terraform uses them to read the project and
# to enable the rest: cloudresourcemanager and serviceusage. README.md enables
# those with gcloud first; they are listed here too so the set is complete.
locals {
  apis = [
    "cloudresourcemanager.googleapis.com",
    "serviceusage.googleapis.com",
    "compute.googleapis.com",
    "container.googleapis.com",
    "sqladmin.googleapis.com",
    "servicenetworking.googleapis.com",
    "artifactregistry.googleapis.com",
    "secretmanager.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "sts.googleapis.com",
    "cloudtrace.googleapis.com",
  ]
}

resource "google_project_service" "apis" {
  for_each = toset(local.apis)

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# The project number is needed for the Workload Identity Federation provider
# name that GitHub Actions uses (projects/<number>/...).
data "google_project" "this" {
  project_id = var.project_id
}
