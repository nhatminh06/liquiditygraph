mock_provider "oci" {
  override_data {
    target = data.oci_core_images.ubuntu
    values = {
      images = [{ id = "ocid1.image.oc1..ubuntu2404" }]
    }
  }
  override_data {
    target = data.oci_objectstorage_namespace.selected
    values = { namespace = "liquiditygraphtest" }
  }
}

run "bounded_private_development" {
  command = plan
  variables {
    tenancy_id          = "ocid1.tenancy.oc1..test"
    region              = "us-ashburn-1"
    availability_domain = "test-AD-1"
    ubuntu_image_id     = "ocid1.image.oc1..ubuntu2404"
    admin_cidr          = "192.0.2.10/32"
    ssh_public_key      = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey"
    alert_email         = "owner@example.invalid"
    bucket_name         = "liquiditygraph-test-artifacts"
  }
  assert {
    condition     = oci_core_instance.dev.shape == "VM.Standard.E5.Flex" && oci_core_instance.dev.shape_config[0].ocpus == 4 && oci_core_instance.dev.shape_config[0].memory_in_gbs == 32
    error_message = "Compute shape or size changed."
  }
  assert {
    condition     = oci_core_instance.dev.source_details[0].boot_volume_size_in_gbs == "100" && oci_core_volume.data.size_in_gbs == "150"
    error_message = "Boot or data volume size changed."
  }
  assert {
    condition     = length(oci_core_security_list.dev.ingress_security_rules) == 1 && one(oci_core_security_list.dev.ingress_security_rules).source == "192.0.2.10/32" && one(one(oci_core_security_list.dev.ingress_security_rules).tcp_options).min == 22
    error_message = "SSH exposure widened."
  }
  assert {
    condition     = oci_objectstorage_bucket.artifacts.access_type == "NoPublicAccess" && oci_budget_budget.development.amount == 225
    error_message = "Storage or budget guard changed."
  }
  assert {
    condition     = oci_identity_compartment.development.name == "liquiditygraph-dev" && oci_identity_compartment.development.compartment_id == var.tenancy_id
    error_message = "Instance must be isolated in the LiquidityGraph compartment."
  }
  assert {
    condition     = output.estimated_30_day_usd < 225
    error_message = "Thirty-day estimate exceeds the approved planning cap."
  }
}

run "reject_public_ssh" {
  command = plan
  variables {
    tenancy_id          = "ocid1.tenancy.oc1..test"
    region              = "us-ashburn-1"
    availability_domain = "test-AD-1"
    ubuntu_image_id     = "ocid1.image.oc1..ubuntu2404"
    admin_cidr          = "0.0.0.0/0"
    ssh_public_key      = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey"
    alert_email         = "owner@example.invalid"
    bucket_name         = "liquiditygraph-test-artifacts"
  }
  expect_failures = [var.admin_cidr]
}

run "reject_oversized_compute" {
  command = plan
  variables {
    tenancy_id          = "ocid1.tenancy.oc1..test"
    region              = "us-ashburn-1"
    availability_domain = "test-AD-1"
    ubuntu_image_id     = "ocid1.image.oc1..ubuntu2404"
    admin_cidr          = "192.0.2.10/32"
    ssh_public_key      = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey"
    alert_email         = "owner@example.invalid"
    bucket_name         = "liquiditygraph-test-artifacts"
    ocpus               = 5
  }
  expect_failures = [var.ocpus]
}

run "private_oke_bastion_access_only" {
  command = plan
  variables {
    tenancy_id          = "ocid1.tenancy.oc1..test"
    region              = "us-chicago-1"
    availability_domain = "test-AD-1"
    ubuntu_image_id     = "ocid1.image.oc1..ubuntu2404"
    admin_cidr          = "192.0.2.10/32"
    ssh_public_key      = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey"
    alert_email         = "owner@example.invalid"
    bucket_name         = "liquiditygraph-test-artifacts"
    oke_api_cidr        = "10.72.2.0/24"
  }
  assert {
    condition     = length(oci_core_security_list.dev.ingress_security_rules) == 1 && one(oci_core_security_list.dev.ingress_security_rules).source == "192.0.2.10/32"
    error_message = "OKE access must not widen ingress."
  }
  assert {
    condition     = length([for r in oci_core_security_list.dev.egress_security_rules : r if r.destination == "10.72.2.0/24" && r.protocol == "6" && length(r.tcp_options) == 1 && try(r.tcp_options[0].min, 0) == 6443 && try(r.tcp_options[0].max, 0) == 6443]) == 1
    error_message = "Bastion access must be only TCP6443 to the reviewed private API subnet."
  }
}
