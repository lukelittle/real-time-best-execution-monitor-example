output "application_id" {
  description = "EMR Serverless application ID"
  value       = aws_emrserverless_application.spark.id
}

output "application_arn" {
  description = "EMR Serverless application ARN"
  value       = aws_emrserverless_application.spark.arn
}

output "application_name" {
  description = "EMR Serverless application name"
  value       = aws_emrserverless_application.spark.name
}
