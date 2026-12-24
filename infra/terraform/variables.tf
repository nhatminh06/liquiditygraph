variable "project_id" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "Provide an existing GCP project ID."
  }
}
variable "billing_account_id" {
  type = string
  validation {
    condition     = can(regex("^[A-F0-9]{6}-[A-F0-9]{6}-[A-F0-9]{6}$", var.billing_account_id))
    error_message = "Provide an existing billing account ID for a later approved apply."
  }
}
variable "region" {
  type    = string
  default = "us-central1"
}
variable "zone" {
  type    = string
  default = "us-central1-a"
  validation {
    condition     = startswith(var.zone, "${var.region}-")
    error_message = "Zone must belong to the configured region."
  }
}
variable "admin_cidr" {
  type = string
  validation {
    condition     = can(cidrhost(var.admin_cidr, 0)) && var.admin_cidr != "0.0.0.0/0"
    error_message = "A restricted administrator CIDR is required."
  }
}
variable "machine_type" {
  type    = string
  default = "e2-standard-2"
  validation {
    condition     = contains(["e2-standard-2", "e2-standard-4"], var.machine_type)
    error_message = "Only bounded E2 development nodes are allowed."
  }
}
variable "max_nodes" {
  type    = number
  default = 2
  validation {
    condition     = var.max_nodes >= 1 && var.max_nodes <= 2
    error_message = "The node pool is capped at two nodes."
  }
}
variable "node_disk_gb" {
  type    = number
  default = 30
  validation {
    condition     = var.node_disk_gb >= 30 && var.node_disk_gb <= 50
    error_message = "Node disks must stay between 30 and 50 GiB."
  }
}
variable "labels" {
  type = map(string)
  default = {
    project     = "liquiditygraph"
    environment = "development"
    managed_by  = "terraform"
  }
}
