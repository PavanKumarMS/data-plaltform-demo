#!/bin/bash
# Deploy dashboard HTML to S3 after `terraform apply`.
# Reads all config from terraform outputs — no hardcoded values.

set -euo pipefail

DASHBOARD_DIR="$(cd "$(dirname "$0")" && pwd)"
TF_DIR="$(cd "$DASHBOARD_DIR/../terraform-data-platform" && pwd)"

cd "$TF_DIR"
export PATH="$HOME/.local/bin:$PATH"

# Pull every value from Terraform — nothing hardcoded.
API_URL=$(terraform output -raw query_api_url)
BUCKET=$(terraform output -raw dashboard_s3_bucket)
CF_DOMAIN=$(terraform output -raw dashboard_url)
REGION=$(terraform output -raw aws_region 2>/dev/null || echo "ap-southeast-2")
DASH_USER=$(terraform output -raw dashboard_username)
DASH_PASS=$(terraform output -raw dashboard_password)

echo "Deploying dashboard..."
echo "  API URL:   $API_URL"
echo "  S3 Bucket: $BUCKET"
echo "  Dashboard: $CF_DOMAIN"

# Inject runtime config into HTML via sed placeholders
cd "$DASHBOARD_DIR"
TMP_HTML=$(mktemp --suffix=.html)
trap 'rm -f "$TMP_HTML"' EXIT

sed \
  -e "s|%%API_URL%%|${API_URL}|g" \
  -e "s|%%DASHBOARD_USER%%|${DASH_USER}|g" \
  -e "s|%%DASHBOARD_PASS%%|${DASH_PASS}|g" \
  index.html > "$TMP_HTML"

aws s3 cp "$TMP_HTML" "s3://${BUCKET}/index.html" \
  --content-type "text/html" \
  --region "$REGION"

# Invalidate CloudFront
CF_ID=$(aws cloudfront list-distributions \
  --query "DistributionList.Items[?Origins.Items[?DomainName=='${BUCKET}.s3.${REGION}.amazonaws.com']].Id" \
  --output text)

if [ -n "$CF_ID" ] && [ "$CF_ID" != "None" ]; then
  echo "  Invalidating CloudFront ($CF_ID)..."
  aws cloudfront create-invalidation --distribution-id "$CF_ID" --paths "/*" > /dev/null
fi

echo ""
echo "Dashboard deployed."
echo "  URL: $CF_DOMAIN"
echo "  Username and password are in Terraform outputs: terraform output -raw dashboard_username"
