# Observability and Monitoring

## Overview

Effective monitoring is crucial for understanding system behavior and ensuring execution quality measurement accuracy. This guide covers all observability aspects of the Best Execution system.

## CloudWatch Dashboard

### Accessing the Dashboard

```bash
# Get dashboard URL from Terraform
cd terraform
terraform output cloudwatch_dashboard_name

# Or construct URL
https://console.aws.amazon.com/cloudwatch/home?region=us-east-1#dashboards:name=bestex-demo-dashboard
```

### Dashboard Widgets

1. **Average Effective Spread (bps)**
   - Shows execution cost over time
   - Expected: 1-3 bps in "best" mode, 5-10 bps in "bad" mode
   - Alert threshold: 5 bps

2. **Price Improvement Rate**
   - Percentage of fills with price improvement
   - Expected: 40-60% in "best" mode, 10-20% in "bad" mode
   - Alert threshold: 30%

3. **Fill Count**
   - Total executions per time period
   - Useful for capacity planning
   - Should correlate with order generation rate

4. **EMR Errors**
   - Recent errors from Spark jobs
   - Critical for troubleshooting
   - Should be empty in normal operation

## CloudWatch Logs

### Log Groups

```bash
# Lambda generators
/aws/lambda/bestex-demo-quote-generator
/aws/lambda/bestex-demo-order-generator
/aws/lambda/bestex-demo-fill-generator

# EMR Serverless
/aws/emr-serverless/applications/{application-id}/jobs/{job-run-id}

# API Gateway
/aws/apigateway/bestex-demo-api
```

### Viewing Logs

```bash
# Tail Lambda logs
aws logs tail /aws/lambda/bestex-demo-quote-generator --follow

# Query for errors
aws logs filter-log-events \
  --log-group-name /aws/lambda/bestex-demo-quote-generator \
  --filter-pattern "ERROR"

# Get EMR job logs
aws emr-serverless get-job-run \
  --application-id $EMR_APP_ID \
  --job-run-id $JOB_RUN_ID
```

### Log Insights Queries

**Find high effective spreads:**
```
fields @timestamp, symbol, venue, effective_spread_bps
| filter effective_spread_bps > 5
| sort @timestamp desc
| limit 100
```

**Count fills by venue:**
```
fields venue
| stats count() by venue
```

**Average metrics by symbol:**
```
fields symbol, effective_spread_bps, price_improvement
| stats avg(effective_spread_bps), avg(price_improvement) by symbol
```

## CloudWatch Metrics

### Custom Metrics

Namespace: `BestExecution`

**Metrics Published:**
- `EffectiveSpreadBps`: Average effective spread
- `PriceImprovementRate`: Percentage with price improvement
- `FillCount`: Number of executions
- `AlertCount`: Number of alerts triggered

**Dimensions:**
- `Venue`: Trading venue (XNAS, XNYS, etc.)
- `Symbol`: Security symbol (AAPL, MSFT, etc.)

### Viewing Metrics

```bash
# Get metric statistics
aws cloudwatch get-metric-statistics \
  --namespace BestExecution \
  --metric-name EffectiveSpreadBps \
  --dimensions Name=Venue,Value=XNAS \
  --start-time 2024-03-09T00:00:00Z \
  --end-time 2024-03-09T23:59:59Z \
  --period 300 \
  --statistics Average
```

### Creating Custom Alarms

```bash
# Alert on high effective spread
aws cloudwatch put-metric-alarm \
  --alarm-name high-effective-spread-xnas \
  --alarm-description "Alert when XNAS effective spread exceeds 5 bps" \
  --metric-name EffectiveSpreadBps \
  --namespace BestExecution \
  --statistic Average \
  --period 300 \
  --evaluation-periods 2 \
  --threshold 5.0 \
  --comparison-operator GreaterThanThreshold \
  --dimensions Name=Venue,Value=XNAS
```

## Kafka Monitoring

### Topic Metrics

**Using Kafka UI (Local):**
- Navigate to http://localhost:8080
- View topic lag, throughput, and partition distribution

**Using AWS Console (MSK):**
- Navigate to MSK console
- Select cluster
- View "Monitoring" tab for throughput and storage metrics

### Consumer Lag

Monitor consumer lag to ensure Spark jobs are keeping up:

```bash
# List consumer groups
kafka-consumer-groups \
  --bootstrap-server $MSK_BOOTSTRAP \
  --command-config client.properties \
  --list

# Describe consumer group
kafka-consumer-groups \
  --bootstrap-server $MSK_BOOTSTRAP \
  --command-config client.properties \
  --group metrics-calculator \
  --describe
```

**Healthy lag:** < 1000 messages
**Warning lag:** 1000-10000 messages
**Critical lag:** > 10000 messages (Spark job may be failing)

## EMR Serverless Monitoring

### Job Status

```bash
# List running jobs
aws emr-serverless list-job-runs \
  --application-id $EMR_APP_ID \
  --states RUNNING

# Get job details
aws emr-serverless get-job-run \
  --application-id $EMR_APP_ID \
  --job-run-id $JOB_RUN_ID
```

### Spark UI

Access Spark UI for detailed job metrics:

1. Get job run ID from EMR console
2. Navigate to "Spark UI" link
3. View stages, tasks, and executors

**Key Metrics:**
- Task duration
- Shuffle read/write
- GC time
- Executor memory usage

### Common Issues

**High GC time:**
- Increase executor memory
- Reduce batch size

**Shuffle spill:**
- Increase shuffle partitions
- Optimize join strategy

**Task failures:**
- Check for data skew
- Review error logs

## DynamoDB Monitoring

### Table Metrics

```bash
# Get table metrics
aws cloudwatch get-metric-statistics \
  --namespace AWS/DynamoDB \
  --metric-name ConsumedReadCapacityUnits \
  --dimensions Name=TableName,Value=bestex-demo-summaries \
  --start-time 2024-03-09T00:00:00Z \
  --end-time 2024-03-09T23:59:59Z \
  --period 300 \
  --statistics Sum
```

### Query Performance

Monitor query latency and throttling:

```bash
# Check for throttled requests
aws cloudwatch get-metric-statistics \
  --namespace AWS/DynamoDB \
  --metric-name UserErrors \
  --dimensions Name=TableName,Value=bestex-demo-summaries \
  --start-time 2024-03-09T00:00:00Z \
  --end-time 2024-03-09T23:59:59Z \
  --period 300 \
  --statistics Sum
```

## Alerting Strategy

### Critical Alerts

1. **EMR Job Failure**
   - Trigger: Job state = FAILED
   - Action: Restart job, investigate logs

2. **High Consumer Lag**
   - Trigger: Lag > 10,000 messages
   - Action: Check Spark job health, scale executors

3. **No Data Flow**
   - Trigger: No messages in topics for 5 minutes
   - Action: Check generators, verify connectivity

### Warning Alerts

1. **High Effective Spread**
   - Trigger: Avg ES > 5 bps for 10 minutes
   - Action: Review routing decisions, check market conditions

2. **Low Price Improvement**
   - Trigger: PI rate < 30% for 10 minutes
   - Action: Investigate venue performance

3. **Increased Latency**
   - Trigger: Processing lag > 30 seconds
   - Action: Check system load, consider scaling

## Performance Metrics

### Target SLAs

- **End-to-end latency**: < 5 seconds (quote to metric)
- **Processing throughput**: 10,000 fills/minute
- **Metric accuracy**: 99.9% (successful joins)
- **System availability**: 99.5%

### Measuring Latency

Add timestamps at each stage:

```python
# In metrics_calculator.py
metrics = metrics.withColumn(
    "processing_latency_ms",
    (current_timestamp().cast("long") * 1000) - col("ts")
)
```

Monitor this metric to ensure timely processing.

## Troubleshooting Checklist

### No Metrics Appearing

1. Check generators are running
2. Verify Kafka topics have data
3. Check Spark jobs are running
4. Review EMR logs for errors
5. Verify network connectivity (VPC, security groups)

### Metrics Look Wrong

1. Verify NBBO calculation is correct
2. Check for locked/crossed markets
3. Review join logic and watermarks
4. Validate input data quality

### High Costs

1. Check EMR job is auto-stopping
2. Verify generators are not over-producing
3. Review DynamoDB request patterns
4. Check for unnecessary data retention

## Best Practices

1. **Set up alerts early**: Don't wait for issues
2. **Monitor consumer lag**: Key indicator of system health
3. **Review logs regularly**: Catch issues before they escalate
4. **Track costs**: Use AWS Cost Explorer
5. **Document incidents**: Build runbooks for common issues

## Next Steps

Continue to [Student Exercises](08-exercises.md) for hands-on learning activities.
