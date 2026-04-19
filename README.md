# Near Real-Time Data Platform — Orders, Payments, Fraud

An end-to-end AWS data platform demo built around three real-world source patterns:
**PostgreSQL (OLTP), Stripe REST API, and SFTP CSV delivery**. Data flows through a
Bronze → Silver → Gold medallion architecture and surfaces in a serverless web dashboard.

> Designed as a reference implementation and interview demo — the entire pipeline can
> be deployed into a fresh AWS account in about 15 minutes.

## What it does

- Generates synthetic data mimicking a real e-commerce business (orders, users, payments, fraud flags)
- Ingests raw data into an S3 Bronze layer in source formats (CSV / NDJSON)
- Transforms with PySpark on EC2 into a validated Silver layer (Parquet, PII-masked)
- Aggregates with AWS Glue into a Gold star schema (`fact_orders`, `fact_payments`, `dim_users` (SCD2), `agg_daily_summary`)
- Catalogs tables in Glue Data Catalog
- Serves a serverless dashboard (S3 + CloudFront + API Gateway + Lambda) that queries Athena live

## Architecture highlights

- **Medallion architecture** — Bronze/Silver/Gold with a quarantine zone for bad data
- **Private VPC** for EC2 workloads — no public IPs, access via SSM Session Manager
- **Serverless consumption layer** — CloudFront + S3 static site + Lambda API Gateway
- **Data quality at every step** — schema contracts, null/orphan quarantine, MD5 file dedup, SCD Type 2
- **Incremental processing** via watermarks (`WHERE updated_at > last_run`)
- **Idempotent reruns** — every row tagged with `run_id` and pipeline metadata
- **Cost-bounded** — Athena scan cap (1 GB/query), VPC Gateway endpoint (no NAT), partitioned Parquet
- **Liquibase** manages source PostgreSQL schema with versioned changelogs

## Repository layout

```
.
├── terraform-data-platform/      # Infrastructure as Code (all AWS resources)
│   ├── provider.tf
│   ├── variables.tf              # Inputs — edit terraform.tfvars
│   ├── s3.tf / vpc.tf / iam.tf   # Core infra
│   ├── ec2.tf / glue.tf          # Compute
│   ├── athena.tf                 # Query engine + workgroup
│   ├── dashboard.tf              # S3 + CloudFront + Lambda for dashboard
│   ├── interviewer_access.tf     # Read-only IAM user + saved queries
│   └── terraform.tfvars.example  # Copy to terraform.tfvars and fill in
├── dashboard/                    # Web dashboard (serverless)
│   ├── index.html                # Single-page app (Plotly.js)
│   ├── lambda/query_handler.py   # Athena / Glue / S3 query backend
│   └── deploy.sh                 # Deploys HTML + invalidates CloudFront
├── schemas/                      # Source schema contracts (v1 JSON)
│   └── *_v1.json
├── liquibase/                    # Source PostgreSQL schema migrations
│   └── changelogs/v001..v005.xml
├── docs/                         # Architecture and monitoring diagrams
├── generate_data.py              # Synthetic data generator (Faker)
├── bronze_to_silver.py           # PySpark ETL (runs on EC2)
├── silver_to_gold.py             # PySpark ETL (runs on AWS Glue)
├── schema_validator.py           # Loads schema contracts, detects drift
├── reset_pipeline.sh             # Wipe Silver+Gold, keep Bronze+scripts
└── requirements.txt
```

## Prerequisites

- AWS account with administrative credentials configured (`aws configure`)
- [Terraform](https://developer.hashicorp.com/terraform/downloads) >= 1.5
- Python 3.11+ with `pip`
- [Docker](https://docs.docker.com/get-docker/) (only if building the optional dashboard container image)
- [AWS Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html) for SSM access to EC2

## Quick start

### 1. Configure Terraform variables

```bash
cd terraform-data-platform
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars` — at minimum set a **globally unique bucket name** and a
**dashboard password**. All other variables have sensible defaults.

> Alternatively keep the password out of the file entirely:
> `export TF_VAR_dashboard_password='your-secure-password'`

### 2. Provision infrastructure

```bash
terraform init
terraform apply
```

Takes ~5 minutes (CloudFront distribution is the longest). On success you'll see
a bundle of outputs including the dashboard URL and connect commands.

### 3. Generate and upload synthetic data

```bash
cd ..
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python generate_data.py --users 10000 --orders 500000 --days 90

BUCKET=$(cd terraform-data-platform && terraform output -raw bucket_name)
REGION=$(cd terraform-data-platform && terraform output -raw aws_region)

aws s3 sync generated_data/postgresql/        "s3://${BUCKET}/bronze/postgresql/"        --region "$REGION"
aws s3 sync generated_data/stripe_api/        "s3://${BUCKET}/bronze/stripe_api/"        --region "$REGION"
aws s3 sync generated_data/sftp_fraud_flags/  "s3://${BUCKET}/bronze/sftp_fraud_flags/"  --region "$REGION"
```

### 4. Run Bronze → Silver on EC2

```bash
INSTANCE_ID=$(cd terraform-data-platform && terraform output -raw ec2_instance_id)
aws ssm start-session --target "$INSTANCE_ID" --region "$REGION"
```

Inside the SSM session the `/home/ec2-user/scripts/` folder is pre-created and
Spark dependencies are installed via user_data. See `bronze_to_silver.py` for the
`spark-submit` command (requires hadoop-aws JARs on the classpath).

### 5. Trigger Silver → Gold (Glue) + Crawler

```bash
aws glue start-job-run --job-name silver-to-gold-etl --region "$REGION"
# wait for SUCCEEDED, then:
aws glue start-crawler --name gold-table-crawler --region "$REGION"
```

### 6. Deploy the dashboard

```bash
bash dashboard/deploy.sh
```

Open the CloudFront URL from `terraform output dashboard_url` and sign in with
the credentials you configured in `terraform.tfvars`.

## Cleanup

```bash
cd terraform-data-platform
terraform destroy
```

`force_destroy = true` is set on the S3 bucket so Terraform will empty it for you.

## Estimated cost

~$125–150/month if everything runs continuously. Biggest line items:
- EC2 `t3.xlarge`: ~$120/mo (stop it when not in use → drops to ~$25/mo)
- VPC Interface Endpoints (3x for SSM): ~$22/mo
- S3 / Glue / Athena: under $5/mo at demo volume

## Safety notes

- The bucket has `force_destroy = true` — fine for a demo, remove this in production
- Dashboard uses client-side auth (credentials embedded in HTML) — acceptable for
  demos but not suitable for sensitive production data; put Cognito or AWS WAF
  in front of CloudFront for real use
- `terraform.tfvars` is gitignored — never commit credentials
- Test restores from backups quarterly (see `docs/` for the BCP diagram)

## License

MIT — see [LICENSE](LICENSE).

## Author

[@PavanKumarMS](https://github.com/PavanKumarMS) · mpavan.k.15@gmail.com

Built as an interview reference for Data Engineer roles — feedback and PRs welcome.
