resource "aws_security_group" "msk" {
  name_prefix = "${var.prefix}-msk-"
  vpc_id      = var.vpc_id
  
  ingress {
    from_port   = 9098
    to_port     = 9098
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.main.cidr_block]
    description = "MSK IAM authentication"
  }
  
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  
  tags = {
    Name = "${var.prefix}-msk-sg"
  }
  
  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_msk_serverless_cluster" "main" {
  cluster_name = "${var.prefix}-cluster"
  
  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.msk.id]
  }
  
  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
  
  tags = {
    Name = "${var.prefix}-msk-serverless"
  }
}

data "aws_vpc" "main" {
  id = var.vpc_id
}
