variable "project_id" {
  description = "Google Cloud Project ID"
  type        = string
  default     = "nyc-road-safety-data-platform"
}

variable "region" {
  description = "Region"
  type        = string
  default     = "europe-central2"
}

variable "location" {
  description = "Project Location"
  type        = string
  default     = "europe-central2"
}

variable "bq_dataset_silver_id" {
  description = "My BigQuery Dataset Name"
  type        = string
  default     = "nyc_accidents_silver"
}

variable "bq_dataset_gold_id" {
  description = "My BigQuery Dataset Name"
  type        = string
  default     = "nyc_accidents_gold"
}

variable "gcs_bucket_name" {
  description = "My Storage Bucket Name"
  type        = string
  default     = "nyc-road-safety-data-lake"
}

variable "gcs_storage_class" {
  description = "Bucket Storage Class"
  type        = string
  default     = "STANDARD"
}