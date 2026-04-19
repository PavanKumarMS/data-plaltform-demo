# ─── Glue Catalog Database ───────────────────────────────────────────────────

resource "aws_glue_catalog_database" "gold" {
  name = "data_platform_gold"

  create_table_default_permission {
    permissions = ["ALL"]

    principal {
      data_lake_principal_identifier = "IAM_ALLOWED_PRINCIPALS"
    }
  }
}

# ─── Glue ETL Job ───────────────────────────────────────────────────────────

resource "aws_glue_job" "silver_to_gold" {
  name     = "silver-to-gold-etl"
  role_arn = aws_iam_role.glue.arn

  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_num_workers

  command {
    name            = "glueetl"
    script_location = "s3://${var.bucket_name}/scripts/silver_to_gold.py"
    python_version  = "3"
  }

  default_arguments = {
    "--silver-path"  = "s3://${var.bucket_name}/silver"
    "--gold-path"    = "s3://${var.bucket_name}/gold"
    "--bronze-path"  = "s3://${var.bucket_name}/bronze"
    "--TempDir"      = "s3://${var.bucket_name}/tmp/"
    "--job-language"  = "python"
    "--job-bookmark-option" = "job-bookmark-disable"
  }

  tags = {
    Project = "data-platform-demo"
  }
}

# ─── Glue Crawler ───────────────────────────────────────────────────────────

resource "aws_glue_crawler" "gold_tables" {
  name          = "gold-table-crawler"
  database_name = aws_glue_catalog_database.gold.name
  role          = aws_iam_role.glue.arn

  s3_target {
    path = "s3://${var.bucket_name}/gold/fact_orders/"
  }

  s3_target {
    path = "s3://${var.bucket_name}/gold/fact_payments/"
  }

  s3_target {
    path = "s3://${var.bucket_name}/gold/dim_users/"
  }

  s3_target {
    path = "s3://${var.bucket_name}/gold/agg_daily_summary/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  depends_on = [aws_s3_object.prefixes]

  tags = {
    Project = "data-platform-demo"
  }
}
