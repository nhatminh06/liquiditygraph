output "cluster_id" { value = oci_containerengine_cluster.oke.id }
output "private_endpoint" { value = oci_containerengine_cluster.oke.endpoints }
output "node_pool_id" { value = oci_containerengine_node_pool.worker.id }
output "repository_paths" { value = { for name, repo in oci_artifacts_container_repository.images : name => repo.display_name } }
output "required_bastion_egress" { value = "TCP 6443 to 10.72.2.0/24; existing K3s subnet egress currently requires a separately reviewed rule" }

output "oke_compartment_id" { value = oci_identity_compartment.oke.id }

data "oci_objectstorage_namespace" "registry" {
  compartment_id = var.compartment_id
}
output "registry_base" {
  value = "ord.ocir.io/${data.oci_objectstorage_namespace.registry.namespace}"
}
