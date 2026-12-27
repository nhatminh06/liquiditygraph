terraform {
  required_version = "= 1.15.9"
  required_providers {
    oci = {
      source  = "oracle/oci"
      version = "= 10.1.0"
    }
  }
}

provider "oci" {
  region = var.region
}
