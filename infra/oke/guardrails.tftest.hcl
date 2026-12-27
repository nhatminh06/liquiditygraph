mock_provider "oci" {
  override_data {
    target = data.oci_core_services.regional
    values = { services = [{ id = "service-osn", name = "All us-chicago-1 Services In Oracle Services Network", cidr_block = "all-ord-services-in-oracle-services-network" }] }
  }
}
variables {
  tenancy_id          = "ocid1.tenancy.oc1..test"
  compartment_id      = "ocid1.compartment.oc1..existing"
  vcn_id              = "ocid1.vcn.oc1..existing"
  availability_domain = "test-AD-1"
  node_image_id       = "ocid1.image.oc1..oke-amd64"
}
run "private_minimal_oke" {
  command = plan
  assert {
    condition     = oci_containerengine_cluster.oke.type == "BASIC_CLUSTER" && !oci_containerengine_cluster.oke.endpoint_config[0].is_public_ip_enabled
    error_message = "Cluster must remain Basic with a private API."
  }
  assert {
    condition     = oci_core_subnet.api.prohibit_public_ip_on_vnic && oci_core_subnet.workers.prohibit_public_ip_on_vnic
    error_message = "API and workers must have no public IPs."
  }
  assert {
    condition     = oci_containerengine_node_pool.worker.node_config_details[0].size == 1 && oci_containerengine_node_pool.worker.node_shape_config[0].ocpus == 4 && oci_containerengine_node_pool.worker.node_shape_config[0].memory_in_gbs == 32
    error_message = "Worker sizing changed from the reviewed single-node profile."
  }
  assert {
    condition     = alltrue([for repo in oci_artifacts_container_repository.images : !repo.is_public && !repo.is_immutable])
    error_message = "OCIR repositories must remain private; unsupported immutability cannot be requested."
  }
  assert {
    condition     = oci_identity_compartment.oke.compartment_id == var.compartment_id
    error_message = "New CSI/worker resources must be isolated below the existing project compartment."
  }
}
run "reject_worker_resize" {
  command = plan
  variables { worker_ocpus = 8 }
  expect_failures = [var.worker_ocpus]
}
