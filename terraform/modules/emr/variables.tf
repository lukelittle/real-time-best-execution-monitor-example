variable "prefix" {
  description = "Prefix for resource names"
  type        = string
}

variable "vpc_id" {
  description = "VPC ID"
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnet IDs"
  type        = list(string)
}

variable "emr_execution_role_arn" {
  description = "EMR execution role ARN"
  type        = string
}

variable "s3_bucket_name" {
  description = "S3 bucket name"
  type        = string
}

variable "msk_bootstrap_brokers" {
  description = "MSK bootstrap brokers"
  type        = string
}

variable "dynamodb_table_name" {
  description = "DynamoDB table name"
  type        = string
}

variable "realized_spread_horizon_s" {
  description = "Realized spread horizon in seconds"
  type        = number
  default     = 5
}

variable "alert_threshold_es_bps" {
  description = "Alert threshold for effective spread (bps)"
  type        = number
  default     = 5.0
}
