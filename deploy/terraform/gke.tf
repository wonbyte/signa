# GKE Autopilot cluster.
#
# Autopilot: Google manages the nodes. You pay per pod request, not per VM, so
# a four-service demo costs little when idle, and there is no node pool to
# size or upgrade. The pod securityContext and resource requests in
# deploy/k8s/base already satisfy Autopilot's policy.
#
# The cluster endpoint is public (reachable from GitHub Actions and Cloud
# Shell) and authenticated with IAM. Nodes are private: they have no external
# IP and reach Google APIs through private_ip_google_access on the subnet.
resource "google_container_cluster" "signa" {
  name     = "signa"
  location = var.region

  enable_autopilot = true

  network    = google_compute_network.vpc.id
  subnetwork = google_compute_subnetwork.gke.id

  # Empty block: GKE picks the pod and Service secondary ranges. Autopilot
  # requires VPC-native networking, which this block turns on.
  ip_allocation_policy {}

  # REGULAR gets Kubernetes minor versions after they have soaked in RAPID.
  # The overlay uses native sidecar containers (initContainers with
  # restartPolicy: Always), which are generally available from Kubernetes
  # 1.33; REGULAR is past that.
  release_channel {
    channel = "REGULAR"
  }

  # Workload Identity Federation for GKE: pods authenticate to Google APIs as a
  # Google service account bound to their Kubernetes service account, with no
  # key files. Autopilot turns this on; it is stated here so the pool name is
  # explicit and the IAM binding in iam.tf can reference it.
  workload_identity_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }

  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
  }

  # This is a demo environment that is created and destroyed on purpose.
  # Production clusters should set this to true.
  deletion_protection = false

  depends_on = [google_project_service.apis]
}
