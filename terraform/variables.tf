variable "project" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "Region for GCP resources"
  type        = string
  default     = "europe-west1"
}

variable "location" {
  description = "Multi-region location for BigQuery and GCS"
  type        = string
  default     = "EU"
}

variable "bq_dataset_name" {
  description = "BigQuery Raw Dataset Name"
  type        = string
  default     = "spotify_data_raw"
}

variable "gcs_bucket_name" {
  description = "GCS Data Lake Bucket Name"
  type        = string
}

variable "gcs_storage_class" {
  description = "Bucket Storage Class"
  type        = string
  default     = "STANDARD"
}

variable "impersonate_service_account" {
  description = "Optional Service Account email for Terraform impersonation"
  type        = string
  default     = ""
}