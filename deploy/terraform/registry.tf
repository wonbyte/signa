# Artifact Registry: the Docker repository the deploy workflow pushes to and
# the cluster pulls from. Images are named
# us-central1-docker.pkg.dev/<project>/signa/<service>:<git sha>.
#
# The cleanup policy keeps the ten newest tags per service and deletes the
# rest, so a push per commit does not grow the repository forever. KEEP with
# most_recent_versions keeps those; a DELETE policy with a condition removes
# the older ones.
resource "google_artifact_registry_repository" "signa" {
  location      = var.region
  repository_id = "signa"
  format        = "DOCKER"
  description   = "signa service images"

  cleanup_policy_dry_run = false

  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 10
    }
  }

  cleanup_policies {
    id     = "delete-old"
    action = "DELETE"
    condition {
      older_than = "2592000s" # 30 days
    }
  }

  depends_on = [google_project_service.apis]
}
