# Cloud SQL for PostgreSQL 16: one instance, one database per service.
#
# Private IP only (ipv4_enabled = false). Nothing on the internet can reach
# the database. Pods connect through the Cloud SQL Auth Proxy sidecar, which
# authenticates to Google with Workload Identity and opens an encrypted tunnel
# to the private IP; see deploy/k8s/overlays/gke.
#
# Database authentication uses a built-in user with a generated password that
# is stored in Secret Manager. IAM database authentication would avoid the
# password, but on PostgreSQL 15 and later an IAM user cannot create tables in
# the public schema until someone runs GRANT by hand, and nothing in this
# pipeline can reach the private instance to do that. The built-in user is a
# member of cloudsqlsuperuser and can run the migrations as is.
resource "google_sql_database_instance" "pg" {
  name             = var.sql_instance_name
  region           = var.region
  database_version = "POSTGRES_16"

  # Terraform-level guard against accidental destroy. False here because this
  # environment is meant to be torn down; set true for production.
  deletion_protection = false

  settings {
    tier = var.sql_tier

    # Shared-core tiers such as db-f1-micro exist only in the ENTERPRISE
    # edition. For PostgreSQL 16 the API defaults to ENTERPRISE_PLUS, which
    # rejects them with "Invalid Tier", so the edition is set explicitly.
    edition = "ENTERPRISE"

    # ZONAL: one zone, no standby. Cheapest. REGIONAL doubles the cost and
    # gives automatic failover; a real deployment would want it.
    availability_type = "ZONAL"
    disk_type         = "PD_SSD"
    disk_size         = 10
    disk_autoresize   = true

    ip_configuration {
      ipv4_enabled    = false
      private_network = google_compute_network.vpc.id
    }

    # Daily backups plus point-in-time recovery. The ledger tables are
    # append-only (S2) and backups are the second copy of that history.
    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
      transaction_log_retention_days = 7
    }

    # The migrations add constraint triggers; nothing needs a database flag.
    insights_config {
      query_insights_enabled = true
    }
  }

  lifecycle {
    # disk_autoresize changes disk_size outside Terraform; do not fight it.
    ignore_changes = [settings[0].disk_size]
  }

  depends_on = [
    google_project_service.apis,
    google_service_networking_connection.private_services,
  ]
}

# One database per service. The services never share tables; the only link
# between them is gRPC and events, so a schema change in one cannot break
# another. The names match the DSNs in deploy/k8s/overlays/gke.
resource "google_sql_database" "service" {
  for_each = toset(var.services)

  name     = "signa_${each.value}"
  instance = google_sql_database_instance.pg.name
}

# 32 alphanumeric characters: about 190 bits of entropy. special = false so
# the password can go straight into a postgres:// URL without percent
# encoding (the DSNs in the overlay are built by kubelet, which does not
# encode anything).
resource "random_password" "db" {
  length  = 32
  special = false
}

resource "google_sql_user" "signa" {
  name     = "signa"
  instance = google_sql_database_instance.pg.name
  password = random_password.db.result

  # Postgres refuses to drop a role that owns objects (the migrated tables),
  # which would wedge "terraform destroy" on the user before the instance.
  # ABANDON drops the user from state only; the instance deletion removes it.
  deletion_policy = "ABANDON"
}

# The password's home. The deploy workflow reads the latest version and
# writes it into the Kubernetes Secret "signa-db" (key "password") that the
# overlay mounts. Terraform state also holds the value, which is why the
# state bucket must stay private.
resource "google_secret_manager_secret" "db_password" {
  secret_id = "signa-db-password"

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "db_password" {
  secret      = google_secret_manager_secret.db_password.id
  secret_data = random_password.db.result
}
