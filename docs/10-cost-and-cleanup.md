# Cost Estimation and Cleanup

## Cost Breakdown

### Development/Learning Mode (Low-Cost)

**Configuration**:
- `low_cost_mode = true`
- Generators run 1 hour/day
- EMR jobs process data during that hour
- Minimal data retention

**Monthly Costs** (approximate):

| Service | Usage | Cost |
|---------|-------|------|
| MSK Serverless | 10 GB ingress/egress per day | $15 |
| EMR Serverless | 1 vCPU-hour/day × 3 jobs | $20 |
| Lambda | 100 invocations/day | $1 |
| DynamoDB | 1M requests/month | $1.25 |
| S3 | 10 GB storage | $0.23 |
| CloudWatch | Logs and metrics | $5 |
| VPC | VPC endpoints | $7 |
| **Total** | | **~$50/month** |

### Active Demo Mode

**Configuration**:
- Generators run continuously
- Higher data volume
- More frequent queries

**Monthly Costs** (approximate):

| Service | Usage | Cost |
|---------|-------|------|
| MSK Serverless | 100 GB ingress/egress per day | $150 |
| EMR Serverless | 24 vCPU-hours/day × 3 jobs | $480 |
| Lambda | 1000 invocations/day | $5 |
| DynamoDB | 10M requests/month | $12.50 |
| S3 | 100 GB storage | $2.30 |
| CloudWatch | Logs and metrics | $20 |
| VPC | VPC endpoints | $7 |
| **Total** | | **~$677/month** |

### Cost Optimization Tips

1. **Use low_cost_mode**: Eliminates NAT Gateway ($32/month)
2. **Run generators intermittently**: Use EventBridge schedules
3. **Set short retention**: 7 days for Kafka, 30 days for S3
4. **Use pre-initialized capacity sparingly**: Only for production
5. **Stop EMR jobs when not in use**: No charges when stopped
6. **Use DynamoDB on-demand**: Pay only for actual usage

## Cost Monitoring

### Set Up Billing Alerts

```bash
aws cloudwatch put-metric-alarm \
  --alarm-name bestex-demo-cost-alert \
  --alarm-description "Alert when estimated charges exceed $100" \
  --metric-name EstimatedCharges \
  --namespace AWS/Billing \
  --statistic Maximum \
  --period 21600 \
  --evaluation-periods 1 \
  --threshold 100 \
  --comparison-operator GreaterThanThreshold \
  --dimensions Name=Currency,Value=USD
```

### View Costs by Service

```bash
# Install AWS Cost Explorer CLI
pip install awscli-plugin-cost-explorer

# View costs for last 7 days
aws ce get-cost-and-usage \
  --time-period Start=2024-03-01,End=2024-03-08 \
  --granularity DAILY \
  --metrics BlendedCost \
  --group-by Type=SERVICE
```

### Tag-Based Cost Tracking

All resources are tagged with:
- `Project = BestExecution`
- `Environment = dev`
- `ManagedBy = Terraform`

Filter costs by these tags in Cost Explorer.

## Cleanup Procedures

### Option 1: Stop Services (Keep Infrastructure)

Stop data generation and processing while keeping infrastructure:

```bash
# Stop generators
curl -X POST $API_ENDPOINT/control/stop

# Stop EMR jobs
python scripts/stop_emr_jobs.py

# Verify no jobs running
aws emr-serverless list-job-runs \
  --application-id $EMR_APP_ID \
  --states RUNNING
```

**Remaining Costs**:
- MSK Serverless: $0 (no data transfer)
- EMR Serverless: $0 (no jobs running)
- DynamoDB: Minimal (on-demand)
- S3: Storage only (~$0.23/month for 10 GB)
- VPC: VPC endpoints (~$7/month)

**Total**: ~$10/month

### Option 2: Destroy Everything

Complete teardown:

```bash
cd terraform

# Review what will be destroyed
terraform plan -destroy

# Destroy all resources
terraform destroy -auto-approve
```

**Important**: This is irreversible. All data will be lost.

### Option 3: Selective Cleanup

Keep some resources for future use:

```bash
# Destroy only compute resources
terraform destroy \
  -target=module.emr \
  -target=module.lambda

# Keep VPC, MSK, S3, DynamoDB for quick restart
```

## Pre-Cleanup Checklist

Before destroying infrastructure:

- [ ] Export any important data from DynamoDB
- [ ] Download metrics from S3 if needed
- [ ] Save CloudWatch dashboard configuration
- [ ] Document any custom configurations
- [ ] Verify no other systems depend on these resources

## Data Export

### Export DynamoDB Table

```bash
# Export to S3
aws dynamodb export-table-to-point-in-time \
  --table-arn arn:aws:dynamodb:us-east-1:ACCOUNT:table/bestex-demo-summaries \
  --s3-bucket bestex-demo-exports \
  --s3-prefix dynamodb-export/ \
  --export-format DYNAMODB_JSON

# Or scan and save locally
aws dynamodb scan \
  --table-name bestex-demo-summaries \
  --output json > summaries_export.json
```

### Download S3 Metrics

```bash
# Sync entire bucket
aws s3 sync s3://bestex-demo-metrics-XXXXX ./local-backup/

# Or download specific paths
aws s3 cp s3://bestex-demo-metrics-XXXXX/metrics/ ./metrics/ --recursive
```

### Export CloudWatch Logs

```bash
# Export log group to S3
aws logs create-export-task \
  --log-group-name /aws/emr-serverless/applications/APP_ID \
  --from 1709251200000 \
  --to 1709337600000 \
  --destination bestex-demo-logs-export \
  --destination-prefix emr-logs/
```

## Restart After Cleanup

If you destroyed everything and want to restart:

```bash
# Re-deploy infrastructure
cd terraform
terraform apply -auto-approve

# Re-upload Spark jobs
export S3_BUCKET=$(terraform output -raw s3_bucket_name)
aws s3 cp ../spark_jobs/ s3://$S3_BUCKET/spark-artifacts/ --recursive

# Recreate Kafka topics
python ../scripts/setup_topics.py

# Start EMR jobs
python ../scripts/start_emr_jobs.py

# Start generators
curl -X POST $(terraform output -raw api_endpoint)/control/start
```

## Cost Comparison: Serverless vs. Traditional

### Traditional Architecture (Always-On)

| Component | Instance Type | Monthly Cost |
|-----------|---------------|--------------|
| Kafka (3 brokers) | m5.large × 3 | $315 |
| Spark (1 master, 2 workers) | m5.xlarge × 3 | $630 |
| NAT Gateway | - | $32 |
| **Total** | | **$977/month** |

**Runs 24/7 regardless of usage**

### Serverless Architecture (This Project)

| Mode | Monthly Cost | Savings |
|------|--------------|---------|
| Development (1 hr/day) | $50 | 95% |
| Active Demo (24/7) | $677 | 31% |

**Scales to zero when not in use**

## Academic/Educational Discounts

### AWS Educate

Students and educators can apply for AWS Educate credits:
- $100-200 in credits
- Access to AWS services
- Learning resources

Apply at: https://aws.amazon.com/education/awseducate/

### AWS Credits for Research

Universities can apply for research credits:
- Up to $10,000 in credits
- For academic research projects
- Requires faculty sponsorship

Apply at: https://aws.amazon.com/grants/

## Questions?

For cost-related questions:
- Check AWS Pricing Calculator: https://calculator.aws/
- Review AWS Cost Management documentation
- Contact AWS Support for billing inquiries

## Summary

- **Development mode**: ~$50/month
- **Active demo**: ~$677/month
- **Stopped (infrastructure only)**: ~$10/month
- **Completely destroyed**: $0

Choose the option that fits your learning timeline and budget.
