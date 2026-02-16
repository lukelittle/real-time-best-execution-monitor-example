variable "prefix" {
  description = "Prefix for resource names"
  type        = string
}

variable "control_lambda_arn" {
  description = "Control Lambda ARN"
  type        = string
}

variable "control_lambda_name" {
  description = "Control Lambda function name"
  type        = string
}
