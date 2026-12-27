# Match only the managed worker instance identities, not every existing VM.
resource "oci_identity_dynamic_group" "workers" {
  compartment_id = var.tenancy_id
  name           = "liquiditygraph-oke-workers"
  description    = "OKE managed workers only; existing K3s instance is excluded"
  matching_rule  = "ANY { ${join(", ", [for node in oci_containerengine_node_pool.worker.nodes : "instance.id = '${node.id}'"])} }"
  freeform_tags  = local.tags
}
resource "oci_identity_policy" "workers" {
  compartment_id = var.compartment_id
  name           = "liquiditygraph-oke-worker-access"
  description    = "Compartment-scoped CSI and private registry access; existing dataset read only"
  statements = [
    "Allow dynamic-group ${oci_identity_dynamic_group.workers.name} to manage volume-family in compartment id ${local.compartment_id}",
    "Allow dynamic-group ${oci_identity_dynamic_group.workers.name} to use instance-family in compartment id ${local.compartment_id}",
    "Allow dynamic-group ${oci_identity_dynamic_group.workers.name} to read repos in compartment id ${local.compartment_id}",
    "Allow dynamic-group ${oci_identity_dynamic_group.workers.name} to read objects in compartment id ${var.compartment_id} where target.bucket.name = 'liquiditygraph-artifacts-dev'"
  ]
  freeform_tags = local.tags
}
