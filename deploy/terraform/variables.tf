# Inputs. Every value has a default for the one real deployment (project
# signa-512617 in us-central1), so "terraform apply" needs no -var flags. The
# variables exist so a second environment can reuse the files unchanged.

variable "project_id" {
  description = "GCP project id (the id, not the name or the number)."
  type        = string
  default     = "signa-512617"
}

variable "region" {
  description = "Region for the cluster, the database, and the registry."
  type        = string
  default     = "us-central1"
}

variable "github_repository" {
  description = "GitHub repository (owner/name) allowed to deploy through Workload Identity Federation."
  type        = string
  default     = "wonbyte/ideal-enigma"
}

variable "sql_instance_name" {
  description = <<-EOT
    Cloud SQL instance name. It is part of the instance connection name
    (<project>:<region>:<name>) that deploy/k8s/overlays/gke hardcodes for the
    Auth Proxy, so change both together. Cloud SQL refuses to reuse a name for
    about a week after deletion; after a destroy, pick a new name.
  EOT
  type        = string
  default     = "signa-pg"
}

variable "sql_tier" {
  description = "Cloud SQL machine tier. db-f1-micro is the cheapest shared-core tier and is enough for a demo."
  type        = string
  default     = "db-f1-micro"
}

variable "services" {
  description = "Service names. One database per service, named signa_<service>."
  type        = list(string)
  default     = ["payments", "claims", "checkout", "remittance"]
}
