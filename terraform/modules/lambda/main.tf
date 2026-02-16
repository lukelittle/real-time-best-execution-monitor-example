# Lambda functions are deployed as container images or zip files
# For this demo, we'll use zip deployment with inline code

# Security group for Lambda functions
resource "aws_security_group" "lambda" {
  name_prefix = "${var.prefix}-lambda-"
  vpc_id      = var.vpc_id
  
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  
  tags = {
    Name = "${var.prefix}-lambda-sg"
  }
}

# Package Lambda functions
data "archive_file" "generators" {
  type        = "zip"
  source_dir  = "${path.module}/../../../generators"
  output_path = "${path.module}/generators.zip"
}

# Quote Generator Lambda
resource "aws_lambda_function" "quote_generator" {
  filename         = data.archive_file.generators.output_path
  function_name    = "${var.prefix}-quote-generator"
  role            = var.lambda_execution_role
  handler         = "quote_generator.lambda_handler"
  source_code_hash = data.archive_file.generators.output_base64sha256
  runtime         = "python3.11"
  timeout         = 300
  memory_size     = 512
  
  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.lambda.id]
  }
  
  environment {
    variables = {
      KAFKA_BROKERS = var.msk_bootstrap_brokers
      S3_BUCKET     = var.s3_bucket_name
    }
  }
  
  tags = {
    Name = "${var.prefix}-quote-generator"
  }
}

# Order Generator Lambda
resource "aws_lambda_function" "order_generator" {
  filename         = data.archive_file.generators.output_path
  function_name    = "${var.prefix}-order-generator"
  role            = var.lambda_execution_role
  handler         = "order_generator.lambda_handler"
  source_code_hash = data.archive_file.generators.output_base64sha256
  runtime         = "python3.11"
  timeout         = 300
  memory_size     = 512
  
  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.lambda.id]
  }
  
  environment {
    variables = {
      KAFKA_BROKERS = var.msk_bootstrap_brokers
      S3_BUCKET     = var.s3_bucket_name
    }
  }
  
  tags = {
    Name = "${var.prefix}-order-generator"
  }
}

# Fill Generator Lambda
resource "aws_lambda_function" "fill_generator" {
  filename         = data.archive_file.generators.output_path
  function_name    = "${var.prefix}-fill-generator"
  role            = var.lambda_execution_role
  handler         = "fill_generator.lambda_handler"
  source_code_hash = data.archive_file.generators.output_base64sha256
  runtime         = "python3.11"
  timeout         = 300
  memory_size     = 1024
  
  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.lambda.id]
  }
  
  environment {
    variables = {
      KAFKA_BROKERS = var.msk_bootstrap_brokers
      S3_BUCKET     = var.s3_bucket_name
      ROUTING_MODE  = var.routing_mode
    }
  }
  
  tags = {
    Name = "${var.prefix}-fill-generator"
  }
}

# Control Lambda (for API Gateway)
resource "aws_lambda_function" "control" {
  filename      = "${path.module}/control_lambda.zip"
  function_name = "${var.prefix}-control"
  role          = var.lambda_execution_role
  handler       = "index.handler"
  runtime       = "python3.11"
  timeout       = 30
  memory_size   = 256
  
  environment {
    variables = {
      PREFIX = var.prefix
    }
  }
  
  tags = {
    Name = "${var.prefix}-control-lambda"
  }
}

# Create control lambda zip inline
resource "local_file" "control_lambda" {
  filename = "${path.module}/control_lambda.py"
  content  = <<-EOT
import json
import boto3

events = boto3.client('events')

def handler(event, context):
    action = event.get('action', 'start')
    prefix = os.environ['PREFIX']
    
    rules = [
        f'{prefix}-quote-generator-schedule',
        f'{prefix}-order-generator-schedule',
        f'{prefix}-fill-generator-schedule'
    ]
    
    if action == 'start':
        for rule in rules:
            events.enable_rule(Name=rule)
        return {'statusCode': 200, 'body': json.dumps('Generators started')}
    else:
        for rule in rules:
            events.disable_rule(Name=rule)
        return {'statusCode': 200, 'body': json.dumps('Generators stopped')}
EOT
}

data "archive_file" "control_lambda" {
  type        = "zip"
  source_file = local_file.control_lambda.filename
  output_path = "${path.module}/control_lambda.zip"
}

# EventBridge rules for scheduled invocation
resource "aws_cloudwatch_event_rule" "quote_generator" {
  name                = "${var.prefix}-quote-generator-schedule"
  description         = "Trigger quote generator"
  schedule_expression = "rate(1 minute)"
  is_enabled          = false  # Start disabled
  
  tags = {
    Name = "${var.prefix}-quote-generator-schedule"
  }
}

resource "aws_cloudwatch_event_target" "quote_generator" {
  rule      = aws_cloudwatch_event_rule.quote_generator.name
  target_id = "QuoteGeneratorLambda"
  arn       = aws_lambda_function.quote_generator.arn
  
  input = jsonencode({
    kafka_brokers     = var.msk_bootstrap_brokers
    duration_seconds  = 60
  })
}

resource "aws_lambda_permission" "quote_generator" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.quote_generator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.quote_generator.arn
}

# Similar rules for order and fill generators
resource "aws_cloudwatch_event_rule" "order_generator" {
  name                = "${var.prefix}-order-generator-schedule"
  description         = "Trigger order generator"
  schedule_expression = "rate(1 minute)"
  is_enabled          = false
  
  tags = {
    Name = "${var.prefix}-order-generator-schedule"
  }
}

resource "aws_cloudwatch_event_target" "order_generator" {
  rule      = aws_cloudwatch_event_rule.order_generator.name
  target_id = "OrderGeneratorLambda"
  arn       = aws_lambda_function.order_generator.arn
  
  input = jsonencode({
    kafka_brokers     = var.msk_bootstrap_brokers
    duration_seconds  = 60
    orders_per_minute = 100
  })
}

resource "aws_lambda_permission" "order_generator" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.order_generator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.order_generator.arn
}

resource "aws_cloudwatch_event_rule" "fill_generator" {
  name                = "${var.prefix}-fill-generator-schedule"
  description         = "Trigger fill generator"
  schedule_expression = "rate(30 seconds)"
  is_enabled          = false
  
  tags = {
    Name = "${var.prefix}-fill-generator-schedule"
  }
}

resource "aws_cloudwatch_event_target" "fill_generator" {
  rule      = aws_cloudwatch_event_rule.fill_generator.name
  target_id = "FillGeneratorLambda"
  arn       = aws_lambda_function.fill_generator.arn
  
  input = jsonencode({
    kafka_brokers     = var.msk_bootstrap_brokers
    duration_seconds  = 30
    routing_mode      = var.routing_mode
  })
}

resource "aws_lambda_permission" "fill_generator" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.fill_generator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.fill_generator.arn
}
