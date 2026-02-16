resource "aws_emrserverless_application" "spark" {
  name          = "${var.prefix}-spark-app"
  release_label = "emr-7.0.0"
  type          = "Spark"
  
  initial_capacity {
    initial_capacity_type = "Driver"
    
    initial_capacity_config {
      worker_count = 1
      
      worker_configuration {
        cpu    = "2 vCPU"
        memory = "4 GB"
      }
    }
  }
  
  initial_capacity {
    initial_capacity_type = "Executor"
    
    initial_capacity_config {
      worker_count = 2
      
      worker_configuration {
        cpu    = "2 vCPU"
        memory = "4 GB"
      }
    }
  }
  
  maximum_capacity {
    cpu    = "20 vCPU"
    memory = "40 GB"
  }
  
  auto_start_configuration {
    enabled = true
  }
  
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }
  
  network_configuration {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.emr.id]
  }
  
  tags = {
    Name = "${var.prefix}-spark-app"
  }
}

resource "aws_security_group" "emr" {
  name_prefix = "${var.prefix}-emr-"
  vpc_id      = var.vpc_id
  
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  
  tags = {
    Name = "${var.prefix}-emr-sg"
  }
}

# CloudWatch log group for EMR
resource "aws_cloudwatch_log_group" "emr" {
  name              = "/aws/emr-serverless/${aws_emrserverless_application.spark.id}"
  retention_in_days = 7
  
  tags = {
    Name = "${var.prefix}-emr-logs"
  }
}
