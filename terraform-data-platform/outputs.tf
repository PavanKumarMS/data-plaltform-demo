output "aws_region" {
  description = "AWS region for all resources"
  value       = var.aws_region
}

output "bucket_name" {
  description = "S3 bucket name"
  value       = aws_s3_bucket.data_platform.id
}

output "ec2_instance_id" {
  description = "EC2 instance ID for SSM session"
  value       = aws_instance.etl.id
}

output "ssm_connect_command" {
  description = "Copy-paste this to SSM into the EC2 instance"
  value       = "aws ssm start-session --target ${aws_instance.etl.id} --region ${var.aws_region}"
}

output "upload_bronze_command" {
  description = "Commands to upload generated data to S3 Bronze layer"
  value       = <<-EOT
    aws s3 sync generated_data/postgresql/ s3://${var.bucket_name}/bronze/postgresql/ --region ${var.aws_region}
    aws s3 sync generated_data/stripe_api/ s3://${var.bucket_name}/bronze/stripe_api/ --region ${var.aws_region}
    aws s3 sync generated_data/sftp_fraud_flags/ s3://${var.bucket_name}/bronze/sftp_fraud_flags/ --region ${var.aws_region}
  EOT
}

output "run_bronze_to_silver_command" {
  description = "SSM command to run Bronze-to-Silver PySpark script on EC2"
  value       = <<-EOT
    aws ssm send-command \
      --instance-ids ${aws_instance.etl.id} \
      --document-name "AWS-RunShellScript" \
      --parameters 'commands=["cd /home/ec2-user/scripts && spark-submit --master local[*] bronze_to_silver.py"]' \
      --region ${var.aws_region}
  EOT
}

output "start_glue_job_command" {
  description = "Command to start the Silver-to-Gold Glue ETL job"
  value       = "aws glue start-job-run --job-name silver-to-gold-etl --region ${var.aws_region}"
}

output "start_crawler_command" {
  description = "Command to start the Gold table crawler"
  value       = "aws glue start-crawler --name gold-table-crawler --region ${var.aws_region}"
}

output "athena_console_url" {
  description = "URL to open Athena console in Sydney region"
  value       = "https://${var.aws_region}.console.aws.amazon.com/athena/home?region=${var.aws_region}#/query-editor"
}

output "vpc_id" {
  description = "VPC ID"
  value       = aws_vpc.main.id
}

output "estimated_monthly_cost" {
  description = "Rough monthly cost estimate"
  value       = "~$125-150/month (EC2 t3.xlarge dominates at ~$120/mo; VPC endpoints ~$22/mo; S3/Glue/Athena minimal for demo usage)"
}

# ─── Interviewer Access Outputs ─────────────────────────────────────────────

output "interviewer_console_url" {
  description = "AWS Console sign-in URL for the interviewer (uses account alias if set, otherwise account ID)"
  value = var.account_alias != "" ? (
    "https://${var.account_alias}.signin.aws.amazon.com/console"
    ) : (
    "https://${data.aws_caller_identity.current.account_id}.signin.aws.amazon.com/console"
  )
}

output "interviewer_username" {
  description = "IAM username for the interviewer"
  value       = aws_iam_user.interviewer.name
}

output "interviewer_password" {
  description = "Initial password for the interviewer (sensitive)"
  value       = aws_iam_user_login_profile.interviewer.password
  sensitive   = true
}

output "interviewer_athena_url" {
  description = "Direct link to Athena query editor with saved queries"
  value       = "https://${var.aws_region}.console.aws.amazon.com/athena/home?region=${var.aws_region}#/query-editor/saved-queries"
}

# ─── Dashboard Outputs ──────────────────────────────────────────────────────

output "dashboard_url" {
  description = "Dashboard URL (CloudFront)"
  value       = "https://${aws_cloudfront_distribution.dashboard.domain_name}"
}

output "dashboard_s3_bucket" {
  description = "S3 bucket for dashboard static files"
  value       = aws_s3_bucket.dashboard.id
}

output "query_api_url" {
  description = "API Gateway URL for Query Explorer"
  value       = "${aws_apigatewayv2_api.query.api_endpoint}/query"
}

output "dashboard_username" {
  description = "Dashboard login username (echoed for deploy script only)"
  value       = var.dashboard_username
  sensitive   = true
}

output "dashboard_password" {
  description = "Dashboard login password (echoed for deploy script only)"
  value       = var.dashboard_password
  sensitive   = true
}
