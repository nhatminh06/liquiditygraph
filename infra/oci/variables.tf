variable "tenancy_id" {
  type        = string
  description = "Existing OCI tenancy OCID; budgets are managed at tenancy scope."
  validation {
    condition     = startswith(var.tenancy_id, "ocid1.tenancy.")
    error_message = "Provide a tenancy OCID."
  }
}

variable "region" {
  type        = string
  description = "Subscribed OCI region confirmed by account preflight."
}

variable "availability_domain" {
  type        = string
  description = "Availability domain with verified VM.Standard.E5.Flex capacity."
}

variable "ubuntu_image_id" {
  type        = string
  description = "Pinned Canonical Ubuntu 24.04 AMD64 image OCID verified in the selected region."
  validation {
    condition     = startswith(var.ubuntu_image_id, "ocid1.image.")
    error_message = "Provide a pinned OCI image OCID."
  }
}

variable "admin_cidr" {
  type        = string
  description = "Owner-approved public IPv4 address as a /32 CIDR for SSH."
  validation {
    condition     = can(cidrhost(var.admin_cidr, 0)) && can(regex("^[0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+/32$", var.admin_cidr))
    error_message = "Provide one approved public IPv4 /32 CIDR."
  }
}

variable "ssh_public_key" {
  type        = string
  description = "Owner's SSH public key; never provide the private key."
  validation {
    condition     = can(regex("^(ssh-ed25519|ssh-rsa) [A-Za-z0-9+/=]+", var.ssh_public_key))
    error_message = "Provide an OpenSSH public key."
  }
}

variable "alert_email" {
  type        = string
  description = "Budget alert recipient."
  validation {
    condition     = can(regex("^[^@[:space:]]+@[^@[:space:]]+\\.[^@[:space:]]+$", var.alert_email))
    error_message = "Provide one budget alert email address."
  }
}

variable "ocpus" {
  type    = number
  default = 4
  validation {
    condition     = var.ocpus >= 1 && var.ocpus <= 4
    error_message = "OCPUs must stay between 1 and 4."
  }
}

variable "memory_gb" {
  type    = number
  default = 32
  validation {
    condition     = var.memory_gb >= 8 && var.memory_gb <= 32
    error_message = "Memory must stay between 8 and 32 GB."
  }
}

variable "data_volume_gb" {
  type    = number
  default = 150
  validation {
    condition     = var.data_volume_gb >= 50 && var.data_volume_gb <= 150
    error_message = "Data volume must stay between 50 and 150 GB."
  }
}

variable "bucket_name" {
  type        = string
  description = "Globally suitable private Object Storage bucket name."
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{5,62}$", var.bucket_name))
    error_message = "Use a lowercase bucket name of 6 to 63 characters."
  }
}

variable "oke_api_cidr" {
  description = "Optional private OKE API destination; reviewed separately before enabling bastion access."
  type        = string
  default     = null
  nullable    = true
  validation {
    condition     = var.oke_api_cidr == null || var.oke_api_cidr == "10.72.2.0/24"
    error_message = "Only the reviewed private OKE API subnet is permitted."
  }
}
