# ─── Project identifiers ──────────────────────────────────────────────────────

variable "project_name" {
  description = "Short identifier prefix used in resource names (lowercase, alphanumeric, hyphens). Keep under 20 chars."
  type        = string
  default     = "data-platform-demo"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,19}$", var.project_name))
    error_message = "project_name must start with a letter, be lowercase alphanumeric/hyphens, and be 3-20 chars."
  }
}

variable "bucket_name" {
  description = "S3 bucket name (must be globally unique across all AWS accounts). Suggest including your account prefix, e.g. 'data-platform-demo-<your-initials>-syd'."
  type        = string

  validation {
    condition     = length(var.bucket_name) >= 3 && length(var.bucket_name) <= 63
    error_message = "S3 bucket names must be between 3 and 63 characters."
  }
}

variable "account_alias" {
  description = "Optional IAM account alias for a cleaner AWS console sign-in URL (e.g. 'acme-data-demo' → https://acme-data-demo.signin.aws.amazon.com/console). Leave empty to skip."
  type        = string
  default     = ""
}

# ─── Region and networking ────────────────────────────────────────────────────

variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "ap-southeast-2"
}

variable "vpc_cidr" {
  description = "CIDR block for the data platform VPC"
  type        = string
  default     = "10.0.0.0/16"
}

variable "private_subnet_cidr" {
  description = "CIDR block for the private subnet"
  type        = string
  default     = "10.0.1.0/24"
}

variable "availability_zone" {
  description = "Availability zone for the private subnet (must be in aws_region)"
  type        = string
  default     = "ap-southeast-2a"
}

# ─── Compute sizing ───────────────────────────────────────────────────────────

variable "instance_type" {
  description = "EC2 instance type for PySpark processing"
  type        = string
  default     = "t3.xlarge"
}

variable "glue_worker_type" {
  description = "Glue worker type (G.1X, G.2X, G.025X)"
  type        = string
  default     = "G.1X"
}

variable "glue_num_workers" {
  description = "Number of Glue workers"
  type        = number
  default     = 2
}

# ─── Cost guardrails ──────────────────────────────────────────────────────────

variable "athena_bytes_cutoff" {
  description = "Maximum bytes scanned per Athena query (cost protection)"
  type        = number
  default     = 1073741824 # 1 GB
}

# ─── Dashboard credentials (REQUIRED — no defaults, must be provided) ────────
# Provide these via terraform.tfvars, environment variables, or -var flags.
# NEVER commit the actual values to git.

variable "dashboard_username" {
  description = "Dashboard login username (provide via terraform.tfvars, do not commit)"
  type        = string

  validation {
    condition     = length(var.dashboard_username) >= 3
    error_message = "dashboard_username must be at least 3 characters."
  }
}

variable "dashboard_password" {
  description = "Dashboard login password (provide via terraform.tfvars or TF_VAR_dashboard_password env var, do not commit)"
  type        = string
  sensitive   = true

  validation {
    condition     = length(var.dashboard_password) >= 12
    error_message = "dashboard_password must be at least 12 characters for basic security."
  }
}
