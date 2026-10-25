# Terraform settings for the signa cloud environment.
#
# State lives in a Google Cloud Storage bucket, not on a laptop, so that a
# second machine (or a later session) sees the same state. The bucket name is
# fixed because the project id is fixed; README.md has the one command that
# creates it before the first "terraform init".
#
# Provider versions are pinned to a minor series. A new major version of the
# google provider changes defaults (8.0 did), so an upgrade is a deliberate
# change here, not a surprise on the next init.
terraform {
  required_version = ">= 1.11"

  backend "gcs" {
    bucket = "signa-512617-tfstate"
    prefix = "signa"
  }

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.8"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.9"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}
