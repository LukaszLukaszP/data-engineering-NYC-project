terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "8.12.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}


resource "google_storage_bucket" "data_lake" {
  name                        = var.gcs_bucket_name
  location                    = var.location
  force_destroy               = false
  storage_class               = var.gcs_storage_class
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
}

resource "google_bigquery_dataset" "silver" {
  dataset_id = var.bq_dataset_silver_id
  location   = var.location
}

resource "google_bigquery_dataset" "gold" {
  dataset_id = var.bq_dataset_gold_id
  location   = var.location
}