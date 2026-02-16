# Deploy to AWS

This guide walks through deploying the Best Execution measurement system to AWS using Terraform.

## Prerequisites

### Required Tools

- AWS CLI v2 configured with appropriate credentials
- Terraform >= 1.5
- Python 3.11+
- Git

### AWS Permissions

Your AWS user/role needs permissions for:
- VPC and networking resources
- MSK Serverless
- EMR Serverless
- Lambda
- S3
- DynamoDB
- IAM role creation
- CloudWatch
- API Gateway

## Step 1: Clone Repository

```bash
git clone <repository-url>
cd real-time-best-execution
```

## Step 2: Configure Terraform Variables

Create a `terraform.tfvars` file:

```hcl
# Required
prefix = "bestex-demo"
region = "us-east-1"

# Optional - Cost Optimization
low_cost_mode = true  # Disables NAT Gateway

# Optional - Routing Configuration
routing_mode = "best"  # or "bad" to test degraded metrics

# Optional - Metric Configuration
realized_spread_horizon_seconds = 5
alert_threshold_effective_spread_bps = 5.0
alert_threshold_price_improvement_rate = 0.30

# Optional - Symbols and Venues
symbols = ["AAPL", "MSFT", "GOOGL", "AMZN", "TSLA"]
venues = ["XNAS", "XNYS", "BATS", "EDGX", "IEX"]
```

## Step 3: Initialize Terraform

```bash
cd terraform
terraform init
```

This downloads required providers and initializes the backend.

## Step 4: Plan Deployment

```bash
terraform plan -var-file=terraform.tfvars
```

Review the planned changes. You should see:
- VPC with 2 private subnets
- MSK Serverless cluster
- EMR Serverless application
- 3 Lambda functions
- S3 bucket
- DynamoDB table
- IAM roles and policies
- API Gateway
- CloudWatch dashboard

## Step 5: Deploy Infrastructure

```bash
terraform apply -var-file=terraform.tfvars
```

Type `yes` when prompted. Deployment takes approximately 10-15 minutes.

**Note**: MSK Serverless cluster creation is the longest step (~10 minutes).

## Step 6: Capture Outputs

After deployment completes, save the outputs:

```bash
terraform output -json > ../outputs.json
```

Key outputs:
- `msk_bootstrap_brokers`: Kafka connection string
- `s3_bucket_name`: Bucket for artifacts
- `dynamodb_table_name`: Table for summaries
- `emr_application_id`: EMR Serverless app ID
- `api_endpoint`: API Gateway URL

## Step 7: Upload Spark Jobs to S3

```bash
export S3_BUCKET=$(terraform output -raw s3_bucket_name)

aws s3 cp ../spark_jobs/nbbo_calculator.py s3://$S3_BUCKET/spark-artifacts/
aws s3 cp ../spark_jobs/metrics_calculator.py s3://$S3_BUCKET/spark-artifacts/
aws s3 cp ../spark_jobs/summary_aggregator.py s3://$S3_BUCKET/spark-artifacts/
```

## Step 8: Create Kafka Topics

From a machine with network access to MSK (e.g., EC2 instance in same VPC):

```bash
export MSK_BOOTSTRAP=$(terraform output -raw msk_bootstrap_brokers)

# Install Kafka client tools
wget https://archive.apache.org/dist/kafka/3.5.0/kafka_3.5.0-2.13.tgz
tar -xzf kafka_3.5.0-2.13.tgz
cd kafka_3.5.0-2.13

# Create topics
for topic in quotes.v1 orders.v1 fills.v1 nbbo.v1 bexec.metrics.v1 bexec.summaries.v1 bexec.alerts.v1 audit.v1; do
  bin/kafka-topics.sh --create \
    --bootstrap-server $MSK_BOOTSTRAP \
    --command-config client.properties \
    --topic $topic \
    --partitions 3 \
    --replication-factor 2 \
    --config retention.ms=604800000
done
```

**client.properties** for MSK IAM auth:
```properties
security.protocol=SASL_SSL
sasl.mechanism=AWS_MSK_IAM
sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler
```

## Step 9: Start EMR Serverless Jobs

```bash
cd ../scripts
python start_emr_jobs.py
```

This starts three Spark Structured Streaming jobs:
1. NBBO Calculator
2. Metrics Calculator
3. Summary Aggregator

## Step 10: Start Data Generators

```bash
export API_ENDPOINT=$(cd ../terraform && terraform output -raw api_endpoint)

curl -X POST $API_ENDPOINT/control/start
```

This enables EventBridge rules that trigger Lambda generators.

## Step 11: Verify Deployment

### Check Kafka Topics

```bash
# List topics
bin/kafka-topics.sh --list \
  --bootstrap-server $MSK_BOOTSTRAP \
  --command-config client.properties

# Consume from nbbo topic
bin/kafka-console-consumer.sh \
  --bootstrap-server $MSK_BOOTSTRAP \
  --consumer.config client.properties \
  --topic nbbo.v1 \
  --from-beginning \
  --max-messages 10
```

### Check EMR Jobs

```bash
aws emr-serverless list-job-runs \
  --application-id $(cd ../terraform && terraform output -raw emr_application_id)
```

### Check CloudWatch Dashboard

```bash
echo "Dashboard URL:"
echo "https://console.aws.amazon.com/cloudwatch/home?region=$AWS_REGION#dashboards:name=$(cd ../terraform && terraform output -raw cloudwatch_dashboard_name)"
```

### Check DynamoDB

```bash
aws dynamodb scan \
  --table-name $(cd ../terraform && terraform output -raw dynamodb_table_name) \
  --limit 10
```

## Troubleshooting

### MSK Connection Issues

If Lambdas can't connect to MSK:
1. Verify Lambda is in same VPC as MSK
2. Check security group allows port 9098
3. Verify IAM role has MSK permissions

### EMR Job Failures

Check logs:
```bash
aws emr-serverless get-job-run \
  --application-id <app-id> \
  --job-run-id <job-run-id>
```

Common issues:
- Incorrect S3 paths
- Missing IAM permissions
- Kafka connection failures

### No Data in Topics

1. Check Lambda logs:
```bash
aws logs tail /aws/lambda/bestex-demo-quote-generator --follow
```

2. Verify EventBridge rules are enabled:
```bash
aws events list-rules --name-prefix bestex-demo
```

## Cost Monitoring

Monitor costs in AWS Cost Explorer:
- MSK Serverless: Pay per GB ingress/egress
- EMR Serverless: Pay per vCPU-hour and GB-hour
- Lambda: Pay per invocation and duration
- DynamoDB: Pay per request (on-demand)
- S3: Pay per GB stored

Expected costs (low-cost mode):
- Development: $50-100/month
- Active demo: $5-10/day

## Next Steps

Continue to [Run the Demo](06-run-demo.md) to interact with the system.
