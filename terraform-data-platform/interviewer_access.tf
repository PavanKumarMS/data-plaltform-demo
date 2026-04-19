# ─── Interviewer IAM User (Read-Only Athena Access) ─────────────────────────

resource "aws_iam_user" "interviewer" {
  name = "data-platform-interviewer"

  tags = {
    Project = "data-platform-demo"
  }
}

resource "aws_iam_user_login_profile" "interviewer" {
  user                    = aws_iam_user.interviewer.name
  password_reset_required = false
}

# ─── Scoped Read-Only Policy ────────────────────────────────────────────────

data "aws_iam_policy_document" "interviewer_access" {
  # Athena: run queries, view results
  statement {
    sid = "AthenaAccess"
    actions = [
      "athena:StartQueryExecution",
      "athena:GetQueryExecution",
      "athena:GetQueryResults",
      "athena:StopQueryExecution",
      "athena:ListQueryExecutions",
      "athena:GetWorkGroup",
      "athena:ListWorkGroups",
      "athena:ListNamedQueries",
      "athena:GetNamedQuery",
      "athena:BatchGetNamedQuery",
    ]
    resources = [
      aws_athena_workgroup.demo.arn,
      "arn:aws:athena:${var.aws_region}:${data.aws_caller_identity.current.account_id}:workgroup/primary",
    ]
  }

  # Glue Catalog: read table metadata
  statement {
    sid = "GlueCatalogReadOnly"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:BatchGetPartition",
    ]
    resources = [
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/data_platform_gold",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/data_platform_gold/*",
    ]
  }

  # S3: read Gold data only
  statement {
    sid = "S3ReadGoldData"
    actions = [
      "s3:GetObject",
      "s3:GetBucketLocation",
    ]
    resources = [
      aws_s3_bucket.data_platform.arn,
      "${aws_s3_bucket.data_platform.arn}/gold/*",
    ]
  }

  # S3: list restricted to gold/ and athena-results/ prefixes only
  statement {
    sid     = "S3ListRestricted"
    actions = ["s3:ListBucket"]
    resources = [aws_s3_bucket.data_platform.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["gold/*", "athena-results/*"]
    }
  }

  # S3: read/write Athena query results (required by Athena to store results)
  statement {
    sid = "S3AthenaResults"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
    ]
    resources = [
      "${aws_s3_bucket.data_platform.arn}/athena-results/*",
    ]
  }
}

resource "aws_iam_user_policy" "interviewer_access" {
  name   = "DataPlatformInterviewerAccess"
  user   = aws_iam_user.interviewer.name
  policy = data.aws_iam_policy_document.interviewer_access.json
}

# ─── Account Alias (clean sign-in URL) ─────────────────────────────────────
# Only created if account_alias variable is provided. Leave empty to skip.

resource "aws_iam_account_alias" "alias" {
  count         = var.account_alias == "" ? 0 : 1
  account_alias = var.account_alias
}

# ─── Pre-Saved Athena Queries ───────────────────────────────────────────────

resource "aws_athena_named_query" "row_counts" {
  name        = "1. Gold Layer Row Counts"
  workgroup   = aws_athena_workgroup.demo.name
  database    = aws_glue_catalog_database.gold.name
  description = "Verify row counts across all Gold tables"
  query       = <<-EOQ
    SELECT 'fact_orders' AS table_name, COUNT(*) AS row_count FROM data_platform_gold.fact_orders
    UNION ALL
    SELECT 'fact_payments', COUNT(*) FROM data_platform_gold.fact_payments
    UNION ALL
    SELECT 'dim_users', COUNT(*) FROM data_platform_gold.dim_users
    UNION ALL
    SELECT 'agg_daily_summary', COUNT(*) FROM data_platform_gold.agg_daily_summary
  EOQ
}

resource "aws_athena_named_query" "revenue_by_day" {
  name        = "2. Daily Revenue Trend"
  workgroup   = aws_athena_workgroup.demo.name
  database    = aws_glue_catalog_database.gold.name
  description = "Revenue and order volume by day"
  query       = <<-EOQ
    SELECT order_date, total_orders, total_revenue, avg_order_value,
           fraud_flagged_orders, fraud_rate_pct
    FROM data_platform_gold.agg_daily_summary
    ORDER BY order_date DESC
    LIMIT 30
  EOQ
}

resource "aws_athena_named_query" "revenue_by_status" {
  name        = "3. Revenue by Order Status"
  workgroup   = aws_athena_workgroup.demo.name
  database    = aws_glue_catalog_database.gold.name
  description = "Order count and revenue grouped by status"
  query       = <<-EOQ
    SELECT status, COUNT(*) AS orders, ROUND(SUM(order_amount), 2) AS revenue
    FROM data_platform_gold.fact_orders
    GROUP BY status
    ORDER BY revenue DESC
  EOQ
}

resource "aws_athena_named_query" "payment_methods" {
  name        = "4. Payment Method Breakdown"
  workgroup   = aws_athena_workgroup.demo.name
  database    = aws_glue_catalog_database.gold.name
  description = "Transaction volume and amounts by payment method"
  query       = <<-EOQ
    SELECT payment_method,
           COUNT(*) AS txn_count,
           ROUND(SUM(amount), 2) AS total_amount,
           ROUND(AVG(amount), 2) AS avg_amount
    FROM data_platform_gold.fact_payments
    GROUP BY payment_method
    ORDER BY total_amount DESC
  EOQ
}

resource "aws_athena_named_query" "fraud_analysis" {
  name        = "5. Fraud Analysis"
  workgroup   = aws_athena_workgroup.demo.name
  database    = aws_glue_catalog_database.gold.name
  description = "Fraud-flagged orders with risk scores"
  query       = <<-EOQ
    SELECT order_id, user_id, order_date, order_amount,
           fraud_type, fraud_reason, fraud_risk_score
    FROM data_platform_gold.fact_orders
    WHERE is_fraud_flagged = true
    ORDER BY fraud_risk_score DESC
    LIMIT 50
  EOQ
}

resource "aws_athena_named_query" "top_customers" {
  name        = "6. Top Customers by Spend"
  workgroup   = aws_athena_workgroup.demo.name
  database    = aws_glue_catalog_database.gold.name
  description = "Most active customers with order and fraud stats"
  query       = <<-EOQ
    SELECT user_id,
           COUNT(*) AS order_count,
           ROUND(SUM(order_amount), 2) AS total_spend,
           SUM(CASE WHEN is_fraud_flagged THEN 1 ELSE 0 END) AS fraud_flags
    FROM data_platform_gold.fact_orders
    GROUP BY user_id
    ORDER BY total_spend DESC
    LIMIT 20
  EOQ
}
