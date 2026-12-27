locals {
  compartment_id = oci_identity_compartment.development.id
  tags = {
    project     = "liquiditygraph"
    environment = "development"
    managed_by  = "terraform"
    milestone   = "oci-m0"
  }
  # Oracle USD list rates: E5 OCPU $0.03/h, memory $0.002/GB-h;
  # block storage $0.0255/GB-month, boot performance 10 VPUs at $0.0017/VPU-GB-month.
  estimated_hourly_compute_usd = var.ocpus * 0.03 + var.memory_gb * 0.002
  estimated_30_day_usd         = local.estimated_hourly_compute_usd * 720 + (100 + var.data_volume_gb) * 0.0255 + 100 * 10 * 0.0017
}

resource "oci_identity_compartment" "development" {
  compartment_id = var.tenancy_id
  name           = "liquiditygraph-dev"
  description    = "Dedicated LiquidityGraph course development resources"
  enable_delete  = true
  freeform_tags  = local.tags
}

data "oci_core_images" "ubuntu" {
  compartment_id           = var.tenancy_id
  operating_system         = "Canonical Ubuntu"
  operating_system_version = "24.04"
  shape                    = "VM.Standard.E5.Flex"
  sort_by                  = "TIMECREATED"
  sort_order               = "DESC"
}

data "oci_objectstorage_namespace" "selected" {
  compartment_id = var.tenancy_id
}

resource "oci_core_vcn" "dev" {
  compartment_id = local.compartment_id
  cidr_blocks    = ["10.72.0.0/16"]
  display_name   = "liquiditygraph-dev"
  dns_label      = "liquiditygraph"
  freeform_tags  = local.tags
}

resource "oci_core_internet_gateway" "dev" {
  compartment_id = local.compartment_id
  vcn_id         = oci_core_vcn.dev.id
  display_name   = "liquiditygraph-dev"
  enabled        = true
  freeform_tags  = local.tags
}

resource "oci_core_route_table" "dev" {
  compartment_id = local.compartment_id
  vcn_id         = oci_core_vcn.dev.id
  display_name   = "liquiditygraph-dev"
  freeform_tags  = local.tags
  route_rules {
    destination       = "0.0.0.0/0"
    destination_type  = "CIDR_BLOCK"
    network_entity_id = oci_core_internet_gateway.dev.id
  }
}

resource "oci_core_security_list" "dev" {
  compartment_id = local.compartment_id
  vcn_id         = oci_core_vcn.dev.id
  display_name   = "liquiditygraph-ssh-only"
  freeform_tags  = local.tags
  ingress_security_rules {
    protocol = "6"
    source   = var.admin_cidr
    tcp_options {
      min = 22
      max = 22
    }
  }
  dynamic "egress_security_rules" {
    for_each = var.oke_api_cidr == null ? [] : [var.oke_api_cidr]
    content {
      protocol    = "6"
      destination = egress_security_rules.value
      tcp_options {
        min = 6443
        max = 6443
      }
    }
  }
  egress_security_rules {
    protocol    = "6"
    destination = "0.0.0.0/0"
    tcp_options {
      min = 53
      max = 53
    }
  }
  egress_security_rules {
    protocol    = "6"
    destination = "0.0.0.0/0"
    tcp_options {
      min = 80
      max = 80
    }
  }
  egress_security_rules {
    protocol    = "6"
    destination = "0.0.0.0/0"
    tcp_options {
      min = 443
      max = 443
    }
  }
  dynamic "egress_security_rules" {
    for_each = [53, 123]
    content {
      protocol    = "17"
      destination = "0.0.0.0/0"
      udp_options {
        min = egress_security_rules.value
        max = egress_security_rules.value
      }
    }
  }
}

resource "oci_core_subnet" "dev" {
  compartment_id             = local.compartment_id
  vcn_id                     = oci_core_vcn.dev.id
  cidr_block                 = "10.72.1.0/24"
  display_name               = "liquiditygraph-dev"
  dns_label                  = "dev"
  prohibit_public_ip_on_vnic = false
  route_table_id             = oci_core_route_table.dev.id
  security_list_ids          = [oci_core_security_list.dev.id]
  freeform_tags              = local.tags
}

resource "oci_core_instance" "dev" {
  availability_domain = var.availability_domain
  compartment_id      = local.compartment_id
  display_name        = "liquiditygraph-dev"
  shape               = "VM.Standard.E5.Flex"
  freeform_tags       = local.tags
  shape_config {
    ocpus         = var.ocpus
    memory_in_gbs = var.memory_gb
  }
  source_details {
    source_type             = "image"
    source_id               = var.ubuntu_image_id
    boot_volume_size_in_gbs = 100
    boot_volume_vpus_per_gb = 10
  }
  create_vnic_details {
    subnet_id        = oci_core_subnet.dev.id
    assign_public_ip = true
    hostname_label   = "liquiditygraph"
  }
  metadata = {
    ssh_authorized_keys = var.ssh_public_key
    user_data           = base64encode(templatefile("${path.module}/bootstrap/cloud-init.yaml", {}))
  }
  preserve_boot_volume = false
  lifecycle {
    precondition {
      condition     = local.estimated_30_day_usd <= 225
      error_message = "Estimated 30-day compute and provisioned storage cost exceeds the $225 cap."
    }
    precondition {
      condition     = contains([for image in data.oci_core_images.ubuntu.images : image.id], var.ubuntu_image_id)
      error_message = "Pinned image is not a Canonical Ubuntu 24.04 image compatible with VM.Standard.E5.Flex."
    }
  }
}

resource "oci_core_volume" "data" {
  availability_domain = var.availability_domain
  compartment_id      = local.compartment_id
  display_name        = "liquiditygraph-data"
  size_in_gbs         = var.data_volume_gb
  vpus_per_gb         = 0
  freeform_tags       = local.tags
}

resource "oci_core_volume_attachment" "data" {
  attachment_type = "paravirtualized"
  instance_id     = oci_core_instance.dev.id
  volume_id       = oci_core_volume.data.id
}

resource "oci_objectstorage_bucket" "artifacts" {
  compartment_id = local.compartment_id
  namespace      = data.oci_objectstorage_namespace.selected.namespace
  name           = var.bucket_name
  access_type    = "NoPublicAccess"
  storage_tier   = "Standard"
  versioning     = "Disabled"
  freeform_tags  = local.tags
}

resource "oci_budget_budget" "development" {
  compartment_id = var.tenancy_id
  display_name   = "LiquidityGraph-development-USD-225"
  amount         = 225
  reset_period   = "MONTHLY"
  target_type    = "COMPARTMENT"
  targets        = [local.compartment_id]
  freeform_tags  = local.tags
}

resource "oci_budget_alert_rule" "actual" {
  for_each       = { "50" = 112.5, "80" = 180, "100" = 225 }
  budget_id      = oci_budget_budget.development.id
  display_name   = "liquiditygraph-actual-${each.key}"
  threshold      = each.value
  threshold_type = "ABSOLUTE"
  type           = "ACTUAL"
  recipients     = var.alert_email
  freeform_tags  = local.tags
}
