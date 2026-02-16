output "lambda_execution_role_arn" {
  description = "Lambda execution role ARN"
  value       = aws_iam_role.lambda_execution.arn
}

output "emr_execution_role_arn" {
  description = "EMR execution role ARN"
  value       = aws_iam_role.emr_execution.arn
}

output "emr_job_role_arn" {
  description = "EMR job role ARN"
  value       = aws_iam_role.emr_job_role.arn
}
