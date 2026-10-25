# Outputs. The first three are the GitHub repository variables the deploy
# workflow reads (Settings -> Secrets and variables -> Actions -> Variables).
# README.md walks through setting them.

output "GCP_PROJECT_ID" {
  description = "GitHub variable: the project id."
  value       = var.project_id
}

output "GCP_WIF_PROVIDER" {
  description = "GitHub variable: full resource name of the Workload Identity Federation provider."
  value       = google_iam_workload_identity_pool_provider.github.name
}

output "GCP_DEPLOYER_SA" {
  description = "GitHub variable: email of the service account the workflow impersonates."
  value       = google_service_account.deployer.email
}

output "cluster_name" {
  value = google_container_cluster.signa.name
}

output "region" {
  value = var.region
}

output "registry" {
  description = "Image name prefix; the workflow appends /<service>:<sha>."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.signa.repository_id}"
}

output "sql_connection_name" {
  description = "Instance connection name the Auth Proxy sidecar in deploy/k8s/overlays/gke must match."
  value       = google_sql_database_instance.pg.connection_name
}

output "db_password_secret" {
  description = "Secret Manager secret id that holds the database password."
  value       = google_secret_manager_secret.db_password.secret_id
}

output "get_credentials" {
  description = "Command that points kubectl at the cluster."
  value       = "gcloud container clusters get-credentials ${google_container_cluster.signa.name} --region ${var.region} --project ${var.project_id}"
}
