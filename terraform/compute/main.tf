terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "8.12.0"
    }
  }
}

provider "google" {
  project = "nyc-road-safety-data-platform"
  region  = "europe-central2"
  zone    = "europe-central2-a"
}

resource "google_service_account" "airflow" {
  account_id   = "nyc-airflow-vm"
  display_name = "NYC Airflow Runtime"
}

resource "google_project_iam_member" "bigquery" {
  for_each = toset([
    "roles/bigquery.jobUser",
    "roles/bigquery.readSessionUser"
  ])

  project = "nyc-road-safety-data-platform"
  role    = each.value
  member  = "serviceAccount:${google_service_account.airflow.email}"
}

resource "google_bigquery_dataset_iam_member" "datasets" {
  for_each = toset([
    "nyc_accidents_silver",
    "nyc_accidents_gold"
  ])

  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.airflow.email}"
}

resource "google_storage_bucket_iam_member" "storage" {
  for_each = toset([
    "roles/storage.objectAdmin",
    "roles/storage.bucketViewer"
  ])

  bucket = "nyc-road-safety-data-lake"
  role   = each.value
  member = "serviceAccount:${google_service_account.airflow.email}"
}

resource "google_compute_network" "network" {
  name                    = "nyc-airflow-network"
  auto_create_subnetworks = false
}

resource "google_compute_subnetwork" "subnet" {
  name          = "nyc-airflow-subnet"
  ip_cidr_range = "10.40.0.0/24"
  region        = "europe-central2"
  network       = google_compute_network.network.id
}

resource "google_compute_firewall" "ssh" {
  name    = "nyc-airflow-iap-ssh"
  network = google_compute_network.network.name

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }

  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["nyc-airflow"]
}

data "google_compute_image" "ubuntu" {
  family  = "ubuntu-2404-lts-amd64"
  project = "ubuntu-os-cloud"
}

resource "google_compute_instance" "airflow" {
  name         = "nyc-airflow-vm"
  machine_type = "e2-standard-4"
  tags         = ["nyc-airflow"]

  boot_disk {
    initialize_params {
      image = data.google_compute_image.ubuntu.self_link
      size  = 50
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.subnet.id

    access_config {}
  }

  service_account {
    email  = google_service_account.airflow.email
    scopes = ["cloud-platform"]
  }
}