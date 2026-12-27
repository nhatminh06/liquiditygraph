# Separate state: existing K3s, VCN, bucket, volumes and budget are not managed here.
locals {
  compartment_id = oci_identity_compartment.oke.id
  tags = {
    project = "liquiditygraph", environment = "development", milestone = "m5-oke", managed_by = "terraform"
  }
  api_cidr    = "10.72.2.0/24"
  worker_cidr = "10.72.3.0/24"
}
data "oci_core_vcn" "existing" {
  vcn_id = var.vcn_id
}
data "oci_core_services" "regional" {}
locals {
  service = one([for s in data.oci_core_services.regional.services : s if startswith(s.name, "All ")])
}
resource "oci_core_nat_gateway" "oke" {
  compartment_id = local.compartment_id
  vcn_id         = var.vcn_id
  display_name   = "liquiditygraph-oke-egress"
  freeform_tags  = local.tags
}
resource "oci_core_service_gateway" "oke" {
  compartment_id = local.compartment_id
  vcn_id         = var.vcn_id
  display_name   = "liquiditygraph-oke-services"
  services {
    service_id = local.service.id
  }
  freeform_tags = local.tags
}
resource "oci_core_route_table" "private" {
  compartment_id = local.compartment_id
  vcn_id         = var.vcn_id
  display_name   = "liquiditygraph-oke-private"
  route_rules {
    destination       = "0.0.0.0/0"
    network_entity_id = oci_core_nat_gateway.oke.id

  }
  route_rules {
    destination       = local.service.cidr_block
    destination_type  = "SERVICE_CIDR_BLOCK"
    network_entity_id = oci_core_service_gateway.oke.id

  }
  freeform_tags = local.tags
}
resource "oci_core_security_list" "api" {
  compartment_id = local.compartment_id
  vcn_id         = var.vcn_id
  display_name   = "liquiditygraph-oke-private-api"
  dynamic "ingress_security_rules" {
    for_each = ["10.72.1.0/24", local.worker_cidr, "10.244.0.0/16"]
    content {
      protocol = "6"
      source   = ingress_security_rules.value
      tcp_options {
        min = 6443
        max = 6443
      }

    }

  }
  ingress_security_rules {
    protocol = "6"
    source   = local.worker_cidr
    tcp_options {
      min = 12250
      max = 12250
    }

  }
  egress_security_rules {
    protocol    = "all"
    destination = local.worker_cidr
  }
  egress_security_rules {
    protocol    = "6"
    destination = "0.0.0.0/0"
    tcp_options {
      min = 443
      max = 443
    }
  }
  freeform_tags = local.tags
}
resource "oci_core_security_list" "workers" {
  compartment_id = local.compartment_id
  vcn_id         = var.vcn_id
  display_name   = "liquiditygraph-oke-workers"
  ingress_security_rules {
    protocol = "all"
    source   = local.worker_cidr
  }
  ingress_security_rules {
    protocol = "all"
    source   = local.api_cidr
  }
  ingress_security_rules {
    protocol = "1"
    source   = "0.0.0.0/0"
    icmp_options {
      type = 3
      code = 4
    }
  }
  egress_security_rules {
    protocol    = "all"
    destination = local.worker_cidr
  }
  egress_security_rules {
    protocol    = "all"
    destination = local.api_cidr
  }
  egress_security_rules {
    protocol    = "6"
    destination = "0.0.0.0/0"
    tcp_options {
      min = 443
      max = 443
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
    protocol    = "17"
    destination = "0.0.0.0/0"
    udp_options {
      min = 53
      max = 53
    }
  }
  egress_security_rules {
    protocol    = "17"
    destination = "0.0.0.0/0"
    udp_options {
      min = 123
      max = 123
    }
  }
  freeform_tags = local.tags
}
resource "oci_core_subnet" "api" {
  compartment_id             = local.compartment_id
  vcn_id                     = var.vcn_id
  cidr_block                 = local.api_cidr
  display_name               = "liquiditygraph-oke-api"
  prohibit_public_ip_on_vnic = true
  route_table_id             = oci_core_route_table.private.id
  security_list_ids          = [oci_core_security_list.api.id]
  freeform_tags              = local.tags
}
resource "oci_core_subnet" "workers" {
  compartment_id             = local.compartment_id
  vcn_id                     = var.vcn_id
  cidr_block                 = local.worker_cidr
  display_name               = "liquiditygraph-oke-workers"
  prohibit_public_ip_on_vnic = true
  route_table_id             = oci_core_route_table.private.id
  security_list_ids          = [oci_core_security_list.workers.id]
  freeform_tags              = local.tags
}
resource "oci_containerengine_cluster" "oke" {
  compartment_id     = local.compartment_id
  name               = "liquiditygraph-oke"
  vcn_id             = var.vcn_id
  kubernetes_version = var.kubernetes_version
  type               = "BASIC_CLUSTER"
  endpoint_config {
    is_public_ip_enabled = false
    subnet_id            = oci_core_subnet.api.id

  }
  cluster_pod_network_options {
    cni_type = "FLANNEL_OVERLAY"
  }
  options {
    kubernetes_network_config {
      pods_cidr     = "10.244.0.0/16"
      services_cidr = "10.96.0.0/16"
    }

  }
  freeform_tags = local.tags
  lifecycle {
    prevent_destroy = true
  }
}
resource "oci_containerengine_node_pool" "worker" {
  compartment_id     = local.compartment_id
  cluster_id         = oci_containerengine_cluster.oke.id
  name               = "liquiditygraph-oke-amd64"
  kubernetes_version = var.kubernetes_version
  node_shape         = "VM.Standard.E5.Flex"
  node_shape_config {
    ocpus         = var.worker_ocpus
    memory_in_gbs = var.worker_memory_gb
  }
  node_source_details {
    source_type             = "IMAGE"
    image_id                = var.node_image_id
    boot_volume_size_in_gbs = 100
  }
  node_config_details {
    size                                = 1
    is_pv_encryption_in_transit_enabled = true
    placement_configs {
      availability_domain = var.availability_domain
      subnet_id           = oci_core_subnet.workers.id
    }
    freeform_tags = local.tags

  }
  initial_node_labels {
    key   = "liquiditygraph/profile"
    value = "sequential"
  }
  freeform_tags = local.tags
}
resource "oci_artifacts_container_repository" "images" {
  for_each       = var.repositories
  compartment_id = local.compartment_id
  display_name   = each.value
  is_public      = false
  # OCIR rejects isImmutable in this region; deployments must use verified digests.
  is_immutable  = false
  freeform_tags = local.tags
}

resource "oci_identity_compartment" "oke" {
  compartment_id = var.compartment_id
  name           = "liquiditygraph-oke"
  description    = "OKE worker/storage isolation from protected K3s resources"
  enable_delete  = false
  freeform_tags  = local.tags
}
