output "instance_id" {
  value = oci_core_instance.dev.id
}
output "instance_public_ip" {
  value = oci_core_instance.dev.public_ip
}
output "compartment_id" {
  value = oci_identity_compartment.development.id
}
output "data_volume_id" {
  value = oci_core_volume.data.id
}
output "data_volume_attachment_id" {
  value = oci_core_volume_attachment.data.id
}
output "artifact_bucket_name" {
  value = oci_objectstorage_bucket.artifacts.name
}
output "estimated_hourly_compute_usd" {
  value = local.estimated_hourly_compute_usd
}
output "estimated_30_day_usd" {
  value = local.estimated_30_day_usd
}
