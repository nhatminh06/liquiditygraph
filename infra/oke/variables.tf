variable "region" {
  default = "us-chicago-1"
  validation {
    condition     = var.region == "us-chicago-1"
    error_message = "Migration is restricted to the existing us-chicago-1 region."
  }
}
variable "tenancy_id" { type = string }
variable "compartment_id" { type = string }
variable "vcn_id" { type = string }
variable "availability_domain" { type = string }
variable "node_image_id" { type = string }
variable "kubernetes_version" {
  default = "v1.35.10"
  validation {
    condition     = var.kubernetes_version == "v1.35.10"
    error_message = "Only the preflight-verified Kubernetes version is qualified for this plan."
  }
}
variable "worker_ocpus" {
  default = 4
  validation {
    condition     = var.worker_ocpus == 4
    error_message = "The reviewed profile uses exactly four OCPUs; resizing requires review."
  }
}
variable "worker_memory_gb" {
  default = 32
  validation {
    condition     = var.worker_memory_gb == 32
    error_message = "The reviewed worker requires 32 GB; memory changes require review."
  }
}
variable "repositories" {
  type    = set(string)
  default = ["liquiditygraph/inference", "liquiditygraph/kafka", "liquiditygraph/flink", "liquiditygraph/redis"]
}
