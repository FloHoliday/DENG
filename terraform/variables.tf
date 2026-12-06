variable "project_id" {
  description = "GCP project of the course (from the lecturer)"
  type        = string
}

variable "region" {
  description = "Location of the bucket and the BigQuery dataset (must be the same for both)"
  type        = string
  default     = "europe-west6" # Zurich
}

variable "bucket_name" {
  description = "Globally unique name of the lake bucket (raw/, bronze/, silver/)"
  type        = string
}

variable "viewers" {
  description = "Reviewers with read-only access to the lake and gold, as IAM members, e.g. [\"user:teacher@hslu.ch\", \"group:peer-team@example.com\"]"
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for m in var.viewers : can(regex("^(user|group):[^@]+@[^@]+$", m))])
    error_message = "Each viewer must look like user:name@example.com or group:name@example.com."
  }
}

variable "public_gold" {
  description = "Make the gold dataset readable by any signed-in Google account (reviewers without a listed email)"
  type        = bool
  default     = false
}
