# ─── EC2 Instance (PySpark Local Mode) ───────────────────────────────────────

resource "aws_instance" "etl" {
  ami                    = data.aws_ami.amazon_linux_2023.id
  instance_type          = var.instance_type
  subnet_id              = aws_subnet.private.id
  iam_instance_profile   = aws_iam_instance_profile.ec2.name
  vpc_security_group_ids = [aws_security_group.ec2.id]

  associate_public_ip_address = false

  user_data = <<-EOF
    #!/bin/bash
    set -ex
    yum update -y
    yum install -y java-17-amazon-corretto python3-pip

    # Setup scripts directory
    mkdir -p /home/ec2-user/scripts
    chown ec2-user:ec2-user /home/ec2-user/scripts

    # Pull requirements.txt from S3 and install pinned versions
    aws s3 cp s3://${var.bucket_name}/scripts/requirements.txt /home/ec2-user/scripts/requirements.txt || true
    if [ -f /home/ec2-user/scripts/requirements.txt ]; then
      pip3 install -r /home/ec2-user/scripts/requirements.txt
    else
      pip3 install pyspark==3.5.3 boto3==1.35.0
    fi

    # Add spark binaries to PATH for all users
    SPARK_BIN=$(python3 -c "import pyspark; print(pyspark.__file__.replace('/__init__.py', '/bin'))")
    echo "export PATH=\$PATH:$SPARK_BIN" >> /etc/profile.d/spark.sh
    echo "export JAVA_HOME=/usr/lib/jvm/java-17-amazon-corretto" >> /etc/profile.d/spark.sh

    chown -R ec2-user:ec2-user /home/ec2-user/scripts
  EOF

  root_block_device {
    volume_size = 30
    volume_type = "gp3"
    encrypted   = true
  }

  metadata_options {
    http_tokens   = "required" # IMDSv2 only
    http_endpoint = "enabled"
  }

  tags = {
    Name    = "data-platform-etl"
    Project = "data-platform-demo"
  }
}
