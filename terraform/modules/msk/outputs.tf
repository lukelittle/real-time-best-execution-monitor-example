output "cluster_arn" {
  description = "MSK cluster ARN"
  value       = aws_msk_serverless_cluster.main.arn
}

output "bootstrap_brokers" {
  description = "MSK bootstrap brokers"
  value       = aws_msk_serverless_cluster.main.bootstrap_brokers_sasl_iam
}

output "cluster_name" {
  description = "MSK cluster name"
  value       = aws_msk_serverless_cluster.main.cluster_name
}

output "security_group_id" {
  description = "MSK security group ID"
  value       = aws_security_group.msk.id
}
