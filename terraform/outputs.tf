output "msk_bootstrap_brokers" {
  description = "MSK Serverless bootstrap brokers"
  value       = module.msk.bootstrap_brokers
  sensitive   = true
}

output "msk_cluster_arn" {
  description = "MSK cluster ARN"
  value       = module.msk.cluster_arn
}

output "s3_bucket_name" {
  description = "S3 bucket for metrics and artifacts"
  value       = module.s3.bucket_name
}

output "dynamodb_table_name" {
  description = "DynamoDB table for summaries"
  value       = module.dynamodb.table_name
}

output "emr_application_id" {
  description = "EMR Serverless application ID"
  value       = module.emr.application_id
}

output "emr_application_arn" {
  description = "EMR Serverless application ARN"
  value       = module.emr.application_arn
}

output "api_endpoint" {
  description = "API Gateway endpoint URL"
  value       = module.api.api_endpoint
}

output "cloudwatch_dashboard_name" {
  description = "CloudWatch dashboard name"
  value       = module.cloudwatch.dashboard_name
}

output "vpc_id" {
  description = "VPC ID"
  value       = module.vpc.vpc_id
}

output "private_subnet_ids" {
  description = "Private subnet IDs"
  value       = module.vpc.private_subnet_ids
}

output "setup_commands" {
  description = "Commands to set up Kafka topics and start jobs"
  value = <<-EOT
    # Export environment variables
    export MSK_BOOTSTRAP_BROKERS="${module.msk.bootstrap_brokers}"
    export S3_BUCKET="${module.s3.bucket_name}"
    export DYNAMODB_TABLE="${module.dynamodb.table_name}"
    export EMR_APP_ID="${module.emr.application_id}"
    export API_ENDPOINT="${module.api.api_endpoint}"
    
    # Create Kafka topics (run from a machine with network access to MSK)
    python scripts/setup_topics.py
    
    # Start EMR Serverless jobs
    python scripts/start_emr_jobs.py
    
    # Start data generators
    curl -X POST ${module.api.api_endpoint}/control/start
    
    # View CloudWatch dashboard
    echo "Dashboard: https://console.aws.amazon.com/cloudwatch/home?region=${var.region}#dashboards:name=${module.cloudwatch.dashboard_name}"
  EOT
}
