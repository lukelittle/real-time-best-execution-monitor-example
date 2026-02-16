# Troubleshooting Guide

## Common Issues and Solutions

### Local Development Issues

#### Issue: Docker Kafka Won't Start

**Symptoms:**
- `docker-compose up` fails
- Kafka container exits immediately
- Port 9092 already in use

**Solutions:**

1. Check if port is already in use:
```bash
lsof -i :9092
# Kill process if needed
kill -9 <PID>
```

2. Clean up Docker volumes:
```bash
docker-compose down -v
docker system prune -a
docker-compose up -d
```

3. Check Docker resources:
- Ensure Docker has at least 4GB RAM allocated
- Check disk space: `df -h`

#### Issue: Spark Job Can't Connect to Kafka

**Symptoms:**
- `org.apache.kafka.common.errors.TimeoutException`
- "Failed to resolve broker"

**Solutions:**

1. Verify Kafka is running:
```bash
docker-compose ps
```

2. Test connectivity:
```bash
kafka-topics --list --bootstrap-server localhost:9092
```

3. Check firewall settings:
```bash
# macOS
sudo pfctl -d  # Disable firewall temporarily

# Linux
sudo ufw status
```

4. Use correct bootstrap servers:
- Local: `localhost:9092`
- Docker network: `kafka:29092`

#### Issue: No Data in Topics

**Symptoms:**
- Topics exist but are empty
- Generators appear to run but no messages

**Solutions:**

1. Check generator logs:
```bash
# Look for errors in terminal output
# Common: Kafka connection refused, serialization errors
```

2. Verify topic creation:
```bash
kafka-topics --describe --topic quotes.v1 --bootstrap-server localhost:9092
```

3. Test manual produce:
```bash
echo '{"test": "message"}' | kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic quotes.v1
```

4. Check Python dependencies:
```bash
pip install -r requirements.txt
```

### AWS Deployment Issues

#### Issue: Terraform Apply Fails

**Symptoms:**
- `Error creating MSK Serverless Cluster`
- `Error creating EMR Serverless Application`
- IAM permission errors

**Solutions:**

1. Check AWS credentials:
```bash
aws sts get-caller-identity
```

2. Verify IAM permissions:
- Ensure user has permissions for VPC, MSK, EMR, Lambda, etc.
- Check for service control policies (SCPs)

3. Check region availability:
```bash
# MSK Serverless not available in all regions
# Use us-east-1, us-west-2, or eu-west-1
```

4. Review Terraform state:
```bash
terraform state list
terraform state show <resource>
```

5. Clean up partial deployment:
```bash
terraform destroy
# Fix issues
terraform apply
```

#### Issue: MSK Cluster Creation Timeout

**Symptoms:**
- Terraform times out after 30 minutes
- MSK cluster stuck in "Creating" state

**Solutions:**

1. Check VPC configuration:
- Ensure at least 2 subnets in different AZs
- Verify subnet CIDR blocks don't overlap

2. Check service quotas:
```bash
aws service-quotas get-service-quota \
  --service-code kafka \
  --quota-code L-XXXXXXXX
```

3. Wait longer:
- MSK Serverless can take 10-15 minutes
- Check AWS console for progress

#### Issue: Lambda Can't Connect to MSK

**Symptoms:**
- Lambda timeout errors
- "Unable to connect to Kafka broker"

**Solutions:**

1. Verify Lambda is in VPC:
```bash
aws lambda get-function-configuration \
  --function-name bestex-demo-quote-generator \
  --query 'VpcConfig'
```

2. Check security groups:
```bash
# Lambda SG must allow outbound to MSK port 9098
# MSK SG must allow inbound from Lambda SG
```

3. Verify IAM permissions:
```bash
# Lambda role needs kafka-cluster:* permissions
aws iam get-role-policy \
  --role-name bestex-lambda-execution \
  --policy-name msk-access
```

4. Test from EC2 in same VPC:
```bash
# Launch EC2 instance in same VPC
# Install Kafka tools
# Test connection to MSK
```

#### Issue: EMR Job Fails Immediately

**Symptoms:**
- Job state: FAILED
- "Application failed to start"

**Solutions:**

1. Check EMR logs:
```bash
aws emr-serverless get-job-run \
  --application-id $EMR_APP_ID \
  --job-run-id $JOB_RUN_ID
```

2. Verify S3 paths:
```bash
# Ensure Spark job files exist
aws s3 ls s3://$S3_BUCKET/spark-artifacts/
```

3. Check IAM role:
```bash
# EMR role needs S3, MSK, DynamoDB permissions
aws iam get-role-policy \
  --role-name bestex-emr-execution \
  --policy-name msk-access
```

4. Review Spark configuration:
- Check for syntax errors in Python code
- Verify Kafka package version matches Spark version

#### Issue: No Data in DynamoDB

**Symptoms:**
- Summaries topic has data
- DynamoDB table is empty

**Solutions:**

1. Check EMR job logs:
```bash
# Look for DynamoDB write errors
aws logs tail /aws/emr-serverless/applications/$EMR_APP_ID --follow
```

2. Verify IAM permissions:
```bash
# EMR role needs dynamodb:PutItem, BatchWriteItem
```

3. Check table configuration:
```bash
aws dynamodb describe-table --table-name bestex-demo-summaries
```

4. Test manual write:
```python
import boto3
dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table('bestex-demo-summaries')
table.put_item(Item={'pk': 'TEST', 'sk': 123, 'data': 'test'})
```

### Data Quality Issues

#### Issue: Metrics Show Null Values

**Symptoms:**
- `effective_spread_bps` is null
- `price_improvement` is null

**Solutions:**

1. Check NBBO availability:
```bash
# Ensure NBBO topic has data
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic nbbo.v1 \
  --max-messages 10
```

2. Review join logic:
- Watermark may be too short
- Time window may be too narrow

3. Check for locked/crossed markets:
```bash
# Look for NBB >= NBO
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic nbbo.v1 | jq 'select(.nbb >= .nbo)'
```

4. Increase watermark:
```python
# In metrics_calculator.py
orders_with_wm = orders_df.withWatermark("event_time", "30 seconds")  # Increase from 10s
```

#### Issue: Unrealistic Metric Values

**Symptoms:**
- Effective spread > 100 bps
- Price improvement is negative for all fills

**Solutions:**

1. Verify formula implementation:
```python
# Check direction indicator
# d = +1 for BUY, -1 for SELL
```

2. Review input data:
```bash
# Check for data corruption
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders.v1 | jq .
```

3. Validate NBBO calculation:
```bash
# Ensure max(bid) and min(ask) logic is correct
```

4. Check timestamp alignment:
- Order timestamp should match NBBO timestamp
- Verify timezone handling

### Performance Issues

#### Issue: High Consumer Lag

**Symptoms:**
- Spark job falling behind
- Lag > 10,000 messages

**Solutions:**

1. Scale EMR executors:
```bash
# Increase maximum capacity in Terraform
maximum_capacity {
  cpu    = "40 vCPU"  # Increase from 20
  memory = "80 GB"
}
```

2. Increase batch size:
```python
# In Spark job
.option("maxOffsetsPerTrigger", "50000")  # Increase from 10000
```

3. Optimize joins:
```python
# Use broadcast join for small tables
from pyspark.sql.functions import broadcast
result = large_df.join(broadcast(small_df), "key")
```

4. Reduce watermark:
```python
# Shorter watermark = less state to maintain
.withWatermark("event_time", "3 seconds")
```

#### Issue: High Costs

**Symptoms:**
- AWS bill higher than expected
- EMR charges accumulating

**Solutions:**

1. Enable auto-stop:
```hcl
# In Terraform
auto_stop_configuration {
  enabled              = true
  idle_timeout_minutes = 15
}
```

2. Reduce generator frequency:
```hcl
# In EventBridge rule
schedule_expression = "rate(5 minutes)"  # Instead of 1 minute
```

3. Use low-cost mode:
```hcl
# In terraform.tfvars
low_cost_mode = true
```

4. Set data retention:
```bash
# Reduce Kafka retention
kafka-configs --alter \
  --bootstrap-server $MSK_BOOTSTRAP \
  --entity-type topics \
  --entity-name quotes.v1 \
  --add-config retention.ms=86400000  # 1 day instead of 7
```

### Debugging Techniques

#### Enable Debug Logging

**Spark:**
```python
spark.sparkContext.setLogLevel("DEBUG")
```

**Kafka:**
```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

#### Add Instrumentation

```python
# Add processing timestamps
df = df.withColumn("processing_ts", current_timestamp())

# Add row counts
df.writeStream \
  .foreachBatch(lambda batch_df, batch_id: 
    print(f"Batch {batch_id}: {batch_df.count()} rows")) \
  .start()
```

#### Use Console Sink

```python
# Write to console for debugging
df.writeStream \
  .format("console") \
  .option("truncate", False) \
  .option("numRows", 100) \
  .start()
```

## Getting Help

### Check Documentation

1. Review relevant docs:
   - [Architecture](04-architecture.md)
   - [Deployment](05-deploy-aws.md)
   - [Observability](07-observability.md)

2. Search for error messages in docs

### Community Resources

- Apache Spark documentation
- AWS MSK documentation
- Kafka documentation
- Stack Overflow

### Contact Support

For AWS-specific issues:
- AWS Support (if you have a support plan)
- AWS re:Post community forums

## Prevention

### Best Practices

1. **Test locally first**: Validate changes before AWS deployment
2. **Use version control**: Track infrastructure and code changes
3. **Monitor proactively**: Set up alerts before issues occur
4. **Document changes**: Keep runbooks updated
5. **Regular backups**: Export DynamoDB data periodically

### Health Checks

Run these checks regularly:

```bash
# 1. Verify all services running
make verify-services

# 2. Check consumer lag
make check-lag

# 3. Validate data quality
make validate-data

# 4. Review costs
aws ce get-cost-and-usage --time-period Start=2024-03-01,End=2024-03-09
```

## Next Steps

If issues persist:
1. Review [Observability](07-observability.md) for monitoring
2. Try [Student Exercises](08-exercises.md) to understand system better
3. Check [Cost and Cleanup](10-cost-and-cleanup.md) if cost-related
