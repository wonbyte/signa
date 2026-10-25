# Network: one VPC, one subnet for the cluster, and private service access so
# Cloud SQL gets a private IP inside this VPC.
#
# Why not the default network: the default VPC has open firewall rules and a
# subnet in every region. A small dedicated VPC is easier to reason about, and
# Terraform can delete it cleanly.
#
# Private service access is how Cloud SQL joins a VPC: Google peers a producer
# network to ours and allocates instances from a range we reserve. The three
# resources below are that reservation and the peering. The database instance
# depends on the peering explicitly because Terraform cannot infer it from the
# instance arguments.
resource "google_compute_network" "vpc" {
  name                    = "signa"
  auto_create_subnetworks = false

  depends_on = [google_project_service.apis]
}

# Autopilot is VPC-native: pods and Services get IPs from secondary ranges of
# the subnet. GKE can allocate those ranges itself (ip_allocation_policy with
# no fixed ranges in gke.tf), so only the primary node range is set here.
# private_ip_google_access lets nodes without public IPs reach Google APIs
# (Artifact Registry pulls, Cloud SQL Admin API for the proxy).
resource "google_compute_subnetwork" "gke" {
  name                     = "signa-gke"
  region                   = var.region
  network                  = google_compute_network.vpc.id
  ip_cidr_range            = "10.10.0.0/20"
  private_ip_google_access = true
}

# Reserved range for Google-managed services (Cloud SQL). /16 is the size the
# Cloud SQL docs recommend so that several instances and later resizes fit.
resource "google_compute_global_address" "private_services" {
  name          = "signa-private-services"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = 16
  network       = google_compute_network.vpc.id
}

resource "google_service_networking_connection" "private_services" {
  network                 = google_compute_network.vpc.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.private_services.name]

  # Without this, "terraform destroy" fails because the peering still exists
  # from the producer side after the instance is gone. REMOVE_PEERING is meant
  # for exactly this: a whole environment being torn down.
  deletion_policy = "REMOVE_PEERING"

  depends_on = [google_project_service.apis]
}
