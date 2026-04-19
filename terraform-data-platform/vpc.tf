# ─── VPC ──────────────────────────────────────────────────────────────────────

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name = "data-platform-vpc"
  }
}

# ─── Private Subnet ──────────────────────────────────────────────────────────

resource "aws_subnet" "private" {
  vpc_id                  = aws_vpc.main.id
  cidr_block              = var.private_subnet_cidr
  availability_zone       = var.availability_zone
  map_public_ip_on_launch = false

  tags = {
    Name = "data-platform-private"
  }
}

# ─── Route Table ─────────────────────────────────────────────────────────────

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "data-platform-private-rt"
  }
}

resource "aws_route_table_association" "private" {
  subnet_id      = aws_subnet.private.id
  route_table_id = aws_route_table.private.id
}

# ─── S3 Gateway Endpoint (free) ─────────────────────────────────────────────

resource "aws_vpc_endpoint" "s3" {
  vpc_id          = aws_vpc.main.id
  service_name    = "com.amazonaws.${var.aws_region}.s3"
  route_table_ids = [aws_route_table.private.id]

  tags = {
    Name = "data-platform-s3-endpoint"
  }
}

# ─── Security Group for VPC Endpoints ────────────────────────────────────────

resource "aws_security_group" "vpc_endpoints" {
  name_prefix = "data-platform-vpce-"
  description = "Allow HTTPS from VPC CIDR for VPC endpoints"
  vpc_id      = aws_vpc.main.id

  ingress {
    description = "HTTPS from VPC"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "data-platform-vpce-sg"
  }
}

# ─── Security Group for EC2 ─────────────────────────────────────────────────

resource "aws_security_group" "ec2" {
  name_prefix = "data-platform-ec2-"
  description = "EC2 outbound to VPC endpoints only"
  vpc_id      = aws_vpc.main.id

  egress {
    description     = "HTTPS to VPC endpoints"
    from_port       = 443
    to_port         = 443
    protocol        = "tcp"
    security_groups = [aws_security_group.vpc_endpoints.id]
  }

  egress {
    description     = "HTTPS to S3 via gateway endpoint (prefix list)"
    from_port       = 443
    to_port         = 443
    protocol        = "tcp"
    prefix_list_ids = [aws_vpc_endpoint.s3.prefix_list_id]
  }

  tags = {
    Name = "data-platform-ec2-sg"
  }
}

# ─── SSM VPC Interface Endpoints ────────────────────────────────────────────

locals {
  ssm_endpoint_services = {
    ssm          = "com.amazonaws.${var.aws_region}.ssm"
    ssmmessages  = "com.amazonaws.${var.aws_region}.ssmmessages"
    ec2messages  = "com.amazonaws.${var.aws_region}.ec2messages"
  }
}

resource "aws_vpc_endpoint" "ssm" {
  for_each = local.ssm_endpoint_services

  vpc_id              = aws_vpc.main.id
  service_name        = each.value
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [aws_subnet.private.id]
  security_group_ids  = [aws_security_group.vpc_endpoints.id]
  private_dns_enabled = true

  tags = {
    Name = "data-platform-${each.key}-endpoint"
  }
}
