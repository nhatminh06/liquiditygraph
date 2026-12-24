mock_provider "google" {
  override_during = plan
  override_data {
    target = data.google_project.selected
    values = { number = "123456789012" }
  }
}
run "bounded_private_development" {
  command = plan
  variables {
    project_id         = "liquiditygraph-dev1"
    billing_account_id = "ABCDEF-123456-789ABC"
    admin_cidr         = "192.0.2.10/32"
  }
  assert {
    condition     = google_container_node_pool.dev.autoscaling[0].max_node_count == 2 && google_container_node_pool.dev.node_config[0].disk_size_gb == 30 && google_container_node_pool.dev.node_config[0].machine_type == "e2-standard-2"
    error_message = "Node count, disk or machine limit changed."
  }
  assert {
    condition     = contains([for block in google_container_cluster.dev.master_authorized_networks_config[0].cidr_blocks : block.cidr_block], "192.0.2.10/32") && google_container_cluster.dev.private_cluster_config[0].enable_private_nodes
    error_message = "Cluster administrative access or private nodes changed."
  }
  assert {
    condition     = google_storage_bucket.artifacts.public_access_prevention == "enforced" && google_storage_bucket.artifacts.uniform_bucket_level_access && !google_storage_bucket.artifacts.force_destroy
    error_message = "Artifact bucket public access or deletion controls changed."
  }
  assert {
    condition     = google_storage_bucket_iam_member.workload_reader.role == "roles/storage.objectViewer" && google_artifact_registry_repository_iam_member.node_pull.role == "roles/artifactregistry.reader"
    error_message = "Artifact IAM widened."
  }
  assert {
    condition     = google_billing_budget.development.amount[0].specified_amount[0].units == "200"
    error_message = "Planned spending alert changed."
  }
}
run "reject_public_admin" {
  command = plan
  variables {
    project_id         = "liquiditygraph-dev1"
    billing_account_id = "ABCDEF-123456-789ABC"
    admin_cidr         = "0.0.0.0/0"
  }
  expect_failures = [var.admin_cidr]
}
run "reject_oversized_pool" {
  command = plan
  variables {
    project_id         = "liquiditygraph-dev1"
    billing_account_id = "ABCDEF-123456-789ABC"
    admin_cidr         = "192.0.2.10/32"
    max_nodes          = 3
  }
  expect_failures = [var.max_nodes]
}
