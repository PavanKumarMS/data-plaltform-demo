# ─── S3 Bucket ────────────────────────────────────────────────────────────────

resource "aws_s3_bucket" "data_platform" {
  bucket        = var.bucket_name
  force_destroy = true

  tags = {
    Name    = var.bucket_name
    Project = "data-platform-demo"
  }
}

resource "aws_s3_bucket_versioning" "data_platform" {
  bucket = aws_s3_bucket.data_platform.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data_platform" {
  bucket = aws_s3_bucket.data_platform.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "data_platform" {
  bucket = aws_s3_bucket.data_platform.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ─── S3 Prefixes (empty objects to create folder structure) ───────────────────

locals {
  s3_prefixes = [
    "bronze/",
    "silver/",
    "gold/",
    "gold/fact_orders/",
    "gold/fact_payments/",
    "gold/dim_users/",
    "gold/agg_daily_summary/",
    "quarantine/",
    "scripts/",
    "athena-results/",
    "tmp/",
  ]
}

resource "aws_s3_object" "prefixes" {
  for_each = toset(local.s3_prefixes)

  bucket  = aws_s3_bucket.data_platform.id
  key     = each.value
  content = ""
}
