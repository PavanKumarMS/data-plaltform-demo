# Data Platform Demo — Terraform Infrastructure

Provisions the full AWS infrastructure for a near real-time data platform demo with a Bronze > Silver > Gold medallion architecture.

## Architecture

- **S3** — Data lake with bronze/silver/gold layers (versioned, KMS-encrypted)
- **VPC** — Fully private, no public IPs. S3 Gateway Endpoint + SSM Interface Endpoints
- **EC2** (t3.xlarge) — PySpark local mode for Bronze-to-Silver ETL
- **Glue** — Silver-to-Gold ETL job + Crawler for Gold table cataloging
- **Athena** — Query engine over Gold layer with cost-protected workgroup

## Prerequisites

- Terraform >= 1.5
- AWS CLI configured (`aws configure`) with permissions to create VPC, EC2, S3, IAM, Glue, Athena resources
- Python 3 with `faker` installed (for data generation)

## Quick Start

```bash
cd terraform-data-platform

# Initialize Terraform
terraform init

# Preview what will be created
terraform plan

# Apply (type 'yes' when prompted)
terraform apply
```

## Post-Apply Steps

### Step 1: Generate Data Locally

```bash
cd ..
python3 generate_data.py --users 10000 --orders 500000 --days 90
```

### Step 2: Upload Data to S3 Bronze Layer

Use the output command from Terraform:

```bash
aws s3 sync generated_data/postgresql/ s3://YOUR_BUCKET_NAME/bronze/postgresql/ --region ap-southeast-2
aws s3 sync generated_data/stripe_api/ s3://YOUR_BUCKET_NAME/bronze/stripe_api/ --region ap-southeast-2
aws s3 sync generated_data/sftp_fraud_flags/ s3://YOUR_BUCKET_NAME/bronze/sftp_fraud_flags/ --region ap-southeast-2
```

### Step 3: Upload PySpark Scripts

```bash
# Upload Glue script to S3
aws s3 cp silver_to_gold.py s3://YOUR_BUCKET_NAME/scripts/silver_to_gold.py --region ap-southeast-2

# Upload Bronze-to-Silver script to EC2 via S3, then SSM
aws s3 cp bronze_to_silver.py s3://YOUR_BUCKET_NAME/scripts/bronze_to_silver.py --region ap-southeast-2

# SSM into EC2 and pull the script
aws ssm start-session --target <instance-id> --region ap-southeast-2
# Inside the session:
aws s3 cp s3://YOUR_BUCKET_NAME/scripts/bronze_to_silver.py /home/ec2-user/scripts/
```

### Step 4: Run Bronze-to-Silver on EC2

Inside the SSM session:

```bash
cd /home/ec2-user/scripts
spark-submit --master "local[*]" bronze_to_silver.py
```

### Step 5: Trigger Glue Job (Silver-to-Gold)

```bash
aws glue start-job-run --job-name silver-to-gold-etl --region ap-southeast-2
```

Monitor the run:

```bash
aws glue get-job-runs --job-name silver-to-gold-etl --region ap-southeast-2
```

### Step 6: Run Crawler to Catalog Gold Tables

```bash
aws glue start-crawler --name gold-table-crawler --region ap-southeast-2
```

### Step 7: Query in Athena

Open the Athena console (use the `athena_console_url` output) and select the `data-platform-demo` workgroup and `data_platform_gold` database.

#### Verification Queries

```sql
-- 1. Row counts per Gold table
SELECT 'fact_orders' AS tbl, COUNT(*) AS cnt FROM data_platform_gold.fact_orders
UNION ALL
SELECT 'fact_payments', COUNT(*) FROM data_platform_gold.fact_payments
UNION ALL
SELECT 'dim_users', COUNT(*) FROM data_platform_gold.dim_users
UNION ALL
SELECT 'agg_daily_summary', COUNT(*) FROM data_platform_gold.agg_daily_summary;

-- 2. Revenue by status
SELECT status, COUNT(*) AS orders, ROUND(SUM(total_amount), 2) AS revenue
FROM data_platform_gold.fact_orders
GROUP BY status
ORDER BY revenue DESC;

-- 3. Top 10 revenue days
SELECT order_date, total_orders, total_revenue
FROM data_platform_gold.agg_daily_summary
ORDER BY total_revenue DESC
LIMIT 10;

-- 4. Payment method breakdown
SELECT payment_method, COUNT(*) AS txn_count, ROUND(SUM(amount_display), 2) AS total
FROM data_platform_gold.fact_payments
GROUP BY payment_method
ORDER BY total DESC;

-- 5. Users with most orders
SELECT u.user_id, u.first_name, u.last_name, COUNT(o.order_id) AS order_count
FROM data_platform_gold.dim_users u
JOIN data_platform_gold.fact_orders o ON u.user_id = o.user_id
GROUP BY u.user_id, u.first_name, u.last_name
ORDER BY order_count DESC
LIMIT 10;

-- 6. Fraud flag rate by day
SELECT order_date, total_orders, fraud_flagged_orders,
       ROUND(100.0 * fraud_flagged_orders / total_orders, 2) AS fraud_pct
FROM data_platform_gold.agg_daily_summary
ORDER BY order_date DESC
LIMIT 30;
```

## Cost Estimate

| Resource | Monthly Cost |
|---|---|
| EC2 t3.xlarge (on-demand, 24/7) | ~$120 |
| VPC Interface Endpoints (3x SSM) | ~$22 |
| S3 storage + requests | ~$2-5 |
| Glue ETL (on-demand runs) | ~$1-3 per run |
| Athena queries | ~$0.01-0.50 |
| **Total** | **~$125-150/month** |

> **Tip:** Stop the EC2 instance when not in use to cut costs to ~$25/month (VPC endpoints only).

## Cleanup

```bash
terraform destroy
```

This will remove all resources including the S3 bucket contents (`force_destroy = true`).
