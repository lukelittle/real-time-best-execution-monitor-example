terraform {
  required_version = ">= 1.5"
  
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
  
  default_tags {
    tags = {
      Project     = "BestExecution"
      Environment = var.environment
      ManagedBy   = "Terraform"
      Purpose     = "Educational"
    }
  }
}

# Data sources
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

# Networking
module "vpc" {
  source = "./modules/vpc"
  
  prefix         = var.prefix
  vpc_cidr       = var.vpc_cidr
  azs            = var.azs
  low_cost_mode  = var.low_cost_mode
}

# MSK Serverless
module "msk" {
  source = "./modules/msk"
  
  prefix             = var.prefix
  vpc_id             = module.vpc.vpc_id
  private_subnet_ids = module.vpc.private_subnet_ids
  
  depends_on = [module.vpc]
}

# S3 for artifacts and metrics
module "s3" {
  source = "./modules/s3"
  
  prefix = var.prefix
}

# DynamoDB for summaries
module "dynamodb" {
  source = "./modules/dynamodb"
  
  prefix = var.prefix
}

# IAM roles
module "iam" {
  source = "./modules/iam"
  
  prefix                = var.prefix
  msk_cluster_arn       = module.msk.cluster_arn
  s3_bucket_arn         = module.s3.bucket_arn
  dynamodb_table_arn    = module.dynamodb.table_arn
  account_id            = data.aws_caller_identity.current.account_id
  region                = data.aws_region.current.name
}

# Lambda functions
module "lambda" {
  source = "./modules/lambda"
  
  prefix                  = var.prefix
  vpc_id                  = module.vpc.vpc_id
  private_subnet_ids      = module.vpc.private_subnet_ids
  msk_bootstrap_brokers   = module.msk.bootstrap_brokers
  lambda_execution_role   = module.iam.lambda_execution_role_arn
  s3_bucket_name          = module.s3.bucket_name
  routing_mode            = var.routing_mode
  
  depends_on = [module.msk, module.iam]
}

# EMR Serverless
module "emr" {
  source = "./modules/emr"
  
  prefix                     = var.prefix
  vpc_id                     = module.vpc.vpc_id
  private_subnet_ids         = module.vpc.private_subnet_ids
  emr_execution_role_arn     = module.iam.emr_execution_role_arn
  s3_bucket_name             = module.s3.bucket_name
  msk_bootstrap_brokers      = module.msk.bootstrap_brokers
  dynamodb_table_name        = module.dynamodb.table_name
  realized_spread_horizon_s  = var.realized_spread_horizon_seconds
  alert_threshold_es_bps     = var.alert_threshold_effective_spread_bps
  
  depends_on = [module.msk, module.iam, module.s3]
}

# API Gateway
module "api" {
  source = "./modules/api"
  
  prefix                = var.prefix
  control_lambda_arn    = module.lambda.control_lambda_arn
  control_lambda_name   = module.lambda.control_lambda_name
  
  depends_on = [module.lambda]
}

# CloudWatch Dashboard
module "cloudwatch" {
  source = "./modules/cloudwatch"
  
  prefix              = var.prefix
  region              = data.aws_region.current.name
  msk_cluster_name    = module.msk.cluster_name
  emr_application_id  = module.emr.application_id
}
