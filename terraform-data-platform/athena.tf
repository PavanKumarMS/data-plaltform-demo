# ─── Athena Workgroup ────────────────────────────────────────────────────────

resource "aws_athena_workgroup" "demo" {
  name = "data-platform-demo"

  configuration {
    enforce_workgroup_configuration = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.data_platform.id}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }

    bytes_scanned_cutoff_per_query = var.athena_bytes_cutoff
  }

  force_destroy = true

  tags = {
    Project = "data-platform-demo"
  }
}
