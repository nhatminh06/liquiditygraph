locals {
  apis = toset([
    "artifactregistry.googleapis.com",
    "cloudbilling.googleapis.com",
    "compute.googleapis.com",
    "container.googleapis.com",
    "iam.googleapis.com",
    "serviceusage.googleapis.com",
    "storage.googleapis.com",
  ])
}

data "google_project" "selected" {
  project_id = var.project_id
}
resource "google_project_service" "required" {
  for_each           = local.apis
  project            = var.project_id
  service            = each.key
  disable_on_destroy = false
}
resource "google_compute_network" "dev" {
  name                    = "liquiditygraph-dev"
  project                 = var.project_id
  auto_create_subnetworks = false
  depends_on              = [google_project_service.required]
}
resource "google_compute_subnetwork" "dev" {
  name          = "liquiditygraph-dev"
  project       = var.project_id
  region        = var.region
  network       = google_compute_network.dev.id
  ip_cidr_range = "10.42.0.0/20"
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.44.0.0/16"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.45.0.0/20"
  }
  private_ip_google_access = true
  log_config {
    aggregation_interval = "INTERVAL_5_SEC"
    flow_sampling        = 0.5
    metadata             = "EXCLUDE_ALL_METADATA"
  }
}
resource "google_service_account" "nodes" {
  project      = var.project_id
  account_id   = "liquiditygraph-nodes"
  display_name = "LiquidityGraph GKE nodes"
  depends_on   = [google_project_service.required]
}
resource "google_service_account" "workload" {
  project      = var.project_id
  account_id   = "liquiditygraph-artifacts"
  display_name = "LiquidityGraph artifact reader"
  depends_on   = [google_project_service.required]
}
resource "google_project_iam_member" "node_logging" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.nodes.email}"
}
resource "google_project_iam_member" "node_metrics" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.nodes.email}"
}
resource "google_container_cluster" "dev" {
  name            = "liquiditygraph-dev"
  project         = var.project_id
  location        = var.zone
  network         = google_compute_network.dev.id
  subnetwork      = google_compute_subnetwork.dev.id
  networking_mode = "VPC_NATIVE"
  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
  remove_default_node_pool    = true
  initial_node_count          = 1
  deletion_protection         = false
  enable_shielded_nodes       = true
  enable_intranode_visibility = true
  network_policy {
    enabled  = true
    provider = "CALICO"
  }
  workload_identity_config {
    workload_pool = "${var.project_id}.svc.id.goog"
  }
  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = "172.16.0.0/28"
  }
  master_authorized_networks_config {
    cidr_blocks {
      cidr_block   = var.admin_cidr
      display_name = "approved-admin"
    }
  }
  release_channel {
    channel = "REGULAR"
  }
  logging_config {
    enable_components = ["SYSTEM_COMPONENTS"]
  }
  monitoring_config {
    enable_components = ["SYSTEM_COMPONENTS"]
  }
  resource_labels = var.labels
  depends_on      = [google_project_service.required]
}
resource "google_container_node_pool" "dev" {
  name       = "dev"
  project    = var.project_id
  location   = var.zone
  cluster    = google_container_cluster.dev.id
  node_count = 1
  autoscaling {
    min_node_count = 1
    max_node_count = var.max_nodes
  }
  management {
    auto_repair  = true
    auto_upgrade = true
  }
  node_config {
    machine_type    = var.machine_type
    disk_size_gb    = var.node_disk_gb
    disk_type       = "pd-balanced"
    image_type      = "COS_CONTAINERD"
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    labels          = var.labels
    workload_metadata_config {
      mode = "GKE_METADATA"
    }
    shielded_instance_config {
      enable_secure_boot          = true
      enable_integrity_monitoring = true
    }
  }
}
resource "google_artifact_registry_repository" "images" {
  project       = var.project_id
  location      = var.region
  repository_id = "liquiditygraph"
  format        = "DOCKER"
  labels        = var.labels
  docker_config {
    immutable_tags = true
  }
  cleanup_policies {
    id     = "retain-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 5
    }
  }
  cleanup_policies {
    id     = "delete-old"
    action = "DELETE"
    condition {
      older_than = "2592000s"
    }
  }
  depends_on = [google_project_service.required]
}
resource "google_storage_bucket" "artifacts" {
  name                        = "${var.project_id}-liquiditygraph-artifacts"
  project                     = var.project_id
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  labels                      = var.labels
  versioning {
    enabled = true
  }
  soft_delete_policy {
    retention_duration_seconds = 604800
  }
  lifecycle_rule {
    action { type = "Delete" }
    condition { age = 30 }
  }
  depends_on = [google_project_service.required]
}
resource "google_storage_bucket_iam_member" "workload_reader" {
  bucket = google_storage_bucket.artifacts.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.workload.email}"
}
resource "google_service_account_iam_member" "gke_workload" {
  service_account_id = google_service_account.workload.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[liquiditygraph/artifact-reader]"
}
resource "google_artifact_registry_repository_iam_member" "node_pull" {
  project    = var.project_id
  location   = var.region
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.nodes.email}"
}
resource "google_billing_budget" "development" {
  billing_account = var.billing_account_id
  display_name    = "LiquidityGraph development USD 200 alert"
  budget_filter {
    projects = ["projects/${data.google_project.selected.number}"]
  }
  amount {
    specified_amount {
      currency_code = "USD"
      units         = "200"
    }
  }
  threshold_rules { threshold_percent = 0.5 }
  threshold_rules { threshold_percent = 0.75 }
  threshold_rules { threshold_percent = 0.9 }
  threshold_rules { threshold_percent = 1.0 }
  depends_on = [google_project_service.required]
}
