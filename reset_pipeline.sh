#!/bin/bash
# ═══════════════════════════════════════════════════════════
# Reset Data Pipeline — Wipe all data EXCEPT scripts/ in S3
# ═══════════════════════════════════════════════════════════
#
# Usage:
#   ./reset_pipeline.sh <bucket-name> [region]
#   ./reset_pipeline.sh my-bucket ap-southeast-2
#
# Or set environment variables:
#   S3_BUCKET=my-bucket AWS_REGION=ap-southeast-2 ./reset_pipeline.sh
#
# What it does:
#   - Deletes: bronze/, silver/, gold/, quarantine/, athena-results/, tmp/
#   - Keeps:   scripts/ (bronze_to_silver.py, silver_to_gold.py)
#   - Recreates empty prefixes so Terraform state stays clean
#
# What it does NOT do:
#   - Does NOT delete the bucket itself
#   - Does NOT touch any Terraform state
#   - Does NOT delete local generated_data/

set -euo pipefail

BUCKET="${1:-${S3_BUCKET:-}}"
REGION="${2:-${AWS_REGION:-ap-southeast-2}}"

if [ -z "$BUCKET" ]; then
  echo "Error: bucket name required"
  echo "Usage: $0 <bucket-name> [region]"
  echo "   or: S3_BUCKET=my-bucket $0"
  exit 1
fi

PREFIXES_TO_WIPE=(
  "bronze/"
  "silver/"
  "gold/"
  "quarantine/"
  "athena-results/"
  "tmp/"
)

echo "═══════════════════════════════════════════════════════"
echo "🔄 Data Platform Pipeline Reset"
echo "═══════════════════════════════════════════════════════"
echo "  Bucket:  s3://${BUCKET}"
echo "  Region:  ${REGION}"
echo "  Wiping:  ${PREFIXES_TO_WIPE[*]}"
echo "  Keeping: scripts/"
echo ""

# Confirm before proceeding
read -p "  Are you sure? (yes/no): " CONFIRM
if [ "$CONFIRM" != "yes" ]; then
  echo "  Aborted."
  exit 0
fi

echo ""

# Wipe each prefix
for PREFIX in "${PREFIXES_TO_WIPE[@]}"; do
  echo "  Deleting s3://${BUCKET}/${PREFIX}..."
  aws s3 rm "s3://${BUCKET}/${PREFIX}" --recursive --region "${REGION}" 2>/dev/null || true
done

echo ""

# Recreate empty prefix markers so the bucket structure stays intact
echo "  Recreating empty prefix markers..."
for PREFIX in "${PREFIXES_TO_WIPE[@]}"; do
  aws s3api put-object \
    --bucket "${BUCKET}" \
    --key "${PREFIX}" \
    --region "${REGION}" \
    --content-length 0 > /dev/null
done

# Also recreate gold sub-prefixes (needed by Glue crawler)
GOLD_SUBPREFIXES=(
  "gold/fact_orders/"
  "gold/fact_payments/"
  "gold/dim_users/"
  "gold/agg_daily_summary/"
)

for PREFIX in "${GOLD_SUBPREFIXES[@]}"; do
  aws s3api put-object \
    --bucket "${BUCKET}" \
    --key "${PREFIX}" \
    --region "${REGION}" \
    --content-length 0 > /dev/null
done

echo ""
echo "═══════════════════════════════════════════════════════"
echo "✅ Reset complete!"
echo "═══════════════════════════════════════════════════════"
echo ""
echo "  scripts/ preserved:"
aws s3 ls "s3://${BUCKET}/scripts/" --region "${REGION}" 2>/dev/null || echo "    (empty)"
echo ""
echo "  Next steps:"
echo "    1. Re-upload bronze data:  aws s3 sync generated_data/postgresql/ s3://${BUCKET}/bronze/postgresql/ --region ${REGION}"
echo "    2. SSM into EC2:           aws ssm start-session --target <instance-id> --region ${REGION}"
echo "    3. Run bronze_to_silver    spark-submit --master 'local[*]' bronze_to_silver.py ..."
echo "    4. Trigger Glue job:       aws glue start-job-run --job-name silver-to-gold-etl --region ${REGION}"
echo "    5. Run crawler:            aws glue start-crawler --name gold-table-crawler --region ${REGION}"
