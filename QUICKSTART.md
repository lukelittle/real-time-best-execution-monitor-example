# Quick Start Guide

Get the Best Execution measurement system running in 10 minutes.

## Local Development (Fastest)

### 1. Prerequisites

```bash
# Install Docker
# Install Python 3.11+
# Install Apache Spark 3.5+

# Verify installations
docker --version
python --version
spark-submit --version
```

### 2. Clone and Install

```bash
git clone <repository-url>
cd real-time-best-execution
pip install -r requirements.txt
```

### 3. Start Kafka

```bash
make docker-up
# Or: docker-compose up -d
```

Wait 30 seconds for Kafka to initialize.

### 4. Create Topics

```bash
make local-setup
# Or: python scripts/setup_local_topics.py
```

### 5. Start System (6 terminals)

**Terminal 1 - Quote Generator:**
```bash
python generators/quote_generator.py --local --duration 600
```

**Terminal 2 - Order Generator:**
```bash
python generators/order_generator.py --local --duration 600
```

**Terminal 3 - Fill Generator:**
```bash
python generators/fill_generator.py --local --duration 600 --routing-mode best
```

**Terminal 4 - NBBO Calculator:**
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_jobs/nbbo_calculator.py \
  --kafka-brokers localhost:9092 \
  --checkpoint-location /tmp/checkpoints/nbbo \
  --local
```

**Terminal 5 - Metrics Calculator:**
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_jobs/metrics_calculator.py \
  --kafka-brokers localhost:9092 \
  --checkpoint-location /tmp/checkpoints/metrics \
  --local
```

**Terminal 6 - Summary Aggregator:**
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_jobs/summary_aggregator.py \
  --kafka-brokers localhost:9092 \
  --checkpoint-location /tmp/checkpoints/summaries \
  --local
```

### 6. View Results

**Kafka UI:**
Open http://localhost:8080 in your browser.

**Console Consumer:**
```bash
# View NBBO
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic nbbo.v1 \
  --from-beginning

# View execution metrics
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.metrics.v1 \
  --from-beginning
```

### 7. Test Bad Routing

Stop Fill Generator (Ctrl+C in Terminal 3) and restart with bad mode:

```bash
python generators/fill_generator.py --local --duration 600 --routing-mode bad
```

Watch for alerts in `bexec.alerts.v1` topic.

## AWS Deployment (Production-Like)

### 1. Prerequisites

```bash
# Install Terraform
terraform --version

# Configure AWS CLI
aws configure
```

### 2. Deploy Infrastructure

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with your settings

terraform init
terraform apply
```

Wait 10-15 minutes for deployment.

### 3. Upload Spark Jobs

```bash
export S3_BUCKET=$(terraform output -raw s3_bucket_name)

aws s3 cp ../spark_jobs/ s3://$S3_BUCKET/spark-artifacts/ --recursive
```

### 4. Create Topics

From an EC2 instance in the same VPC:

```bash
python scripts/setup_topics.py --msk-bootstrap $MSK_BOOTSTRAP
```

### 5. Start EMR Jobs

```bash
python scripts/start_emr_jobs.py
```

### 6. Start Generators

```bash
export API_ENDPOINT=$(terraform output -raw api_endpoint)
curl -X POST $API_ENDPOINT/control/start
```

### 7. View Dashboard

```bash
echo "Dashboard: https://console.aws.amazon.com/cloudwatch/home?region=us-east-1#dashboards:name=$(terraform output -raw cloudwatch_dashboard_name)"
```

## What You Should See

### Normal Operation (Best Routing)

- **Effective Spread**: 1-3 basis points
- **Price Improvement Rate**: 40-60%
- **At-or-Better Rate**: 85-95%
- **No Alerts**

### Degraded Operation (Bad Routing)

- **Effective Spread**: 5-10 basis points (worse)
- **Price Improvement Rate**: 10-20% (lower)
- **At-or-Better Rate**: 50-70% (lower)
- **Alerts Firing**

## Troubleshooting

### Kafka Not Starting

```bash
docker-compose logs kafka
# Look for errors
# Try: docker-compose down -v && docker-compose up -d
```

### Spark Job Fails

```bash
# Check Spark logs
# Common issue: Missing Kafka package
# Solution: Ensure --packages flag is correct
```

### No Data in Topics

```bash
# Check generators are running
ps aux | grep generator

# Check Kafka connectivity
kafka-topics --list --bootstrap-server localhost:9092
```

### AWS Deployment Issues

```bash
# Check Terraform state
terraform show

# Check CloudWatch logs
aws logs tail /aws/lambda/bestex-demo-quote-generator --follow
```

## Next Steps

- Read [Documentation](docs/00-overview.md)
- Try [Student Exercises](docs/08-exercises.md)
- Explore [Blog Post](blog/posts/real-time-best-execution-finra-5310.md)

## Stop Everything

### Local

```bash
# Stop all generators and Spark jobs (Ctrl+C in each terminal)
make docker-down
# Or: docker-compose down
```

### AWS

```bash
# Stop generators
curl -X POST $API_ENDPOINT/control/stop

# Stop EMR jobs
python scripts/stop_emr_jobs.py

# Destroy infrastructure (optional)
cd terraform && terraform destroy
```

## Getting Help

- Check [Troubleshooting Guide](docs/09-troubleshooting.md)
- Review [Architecture Documentation](docs/04-architecture.md)
- Open an issue on GitHub

## Estimated Time

- **Local setup**: 10 minutes
- **AWS deployment**: 20 minutes
- **Understanding system**: 1-2 hours
- **Completing exercises**: 4-8 hours

Happy learning!
