# ─── Shared S3 Policy Document ────────────────────────────────────────────────

data "aws_iam_policy_document" "s3_access" {
  statement {
    sid = "BucketLevelAccess"
    actions = [
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [aws_s3_bucket.data_platform.arn]
  }

  statement {
    sid = "ObjectLevelAccess"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = ["${aws_s3_bucket.data_platform.arn}/*"]
  }
}

resource "aws_iam_policy" "s3_access" {
  name   = "DataPlatformS3Access"
  policy = data.aws_iam_policy_document.s3_access.json

  tags = {
    Project = "data-platform-demo"
  }
}

# ─── EC2 Role (DataPlatformEC2Role) ─────────────────────────────────────────

data "aws_iam_policy_document" "ec2_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ec2" {
  name               = "DataPlatformEC2Role"
  assume_role_policy = data.aws_iam_policy_document.ec2_trust.json

  tags = {
    Project = "data-platform-demo"
  }
}

resource "aws_iam_role_policy_attachment" "ec2_ssm" {
  role       = aws_iam_role.ec2.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy_attachment" "ec2_s3" {
  role       = aws_iam_role.ec2.name
  policy_arn = aws_iam_policy.s3_access.arn
}

resource "aws_iam_instance_profile" "ec2" {
  name = "DataPlatformEC2Profile"
  role = aws_iam_role.ec2.name
}

# ─── Glue Role (GlueETLRole) ────────────────────────────────────────────────

data "aws_iam_policy_document" "glue_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "GlueETLRole"
  assume_role_policy = data.aws_iam_policy_document.glue_trust.json

  tags = {
    Project = "data-platform-demo"
  }
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy_attachment" "glue_s3" {
  role       = aws_iam_role.glue.name
  policy_arn = aws_iam_policy.s3_access.arn
}

# Glue catalog access for the Gold database
data "aws_iam_policy_document" "glue_catalog" {
  statement {
    sid = "GlueCatalogAccess"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:BatchCreatePartition",
      "glue:BatchGetPartition",
    ]
    resources = [
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/data_platform_gold",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/data_platform_gold/*",
    ]
  }
}

resource "aws_iam_role_policy" "glue_catalog" {
  name   = "GlueCatalogAccess"
  role   = aws_iam_role.glue.name
  policy = data.aws_iam_policy_document.glue_catalog.json
}
