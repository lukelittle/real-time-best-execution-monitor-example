# Run the Demo

This guide shows how to run the Best Execution measurement system and observe execution quality metrics.

## Prerequisites

- System deployed to AWS (see [Deploy to AWS](05-deploy-aws.md))
- OR local environment running (see below for local setup)

## Local Setup (Alternative to AWS)

### Start Kafka

```bash
docker-compose up -d
```

Wait for Kafka to be ready (~30 seconds):
```bash
docker-compose logs -f kafka
# Wait for "started (kafka.server.KafkaServer)"
```

### Create Topics

```bash
python scripts/setup_local_topics.py
```

### Start Generators

In separate terminals:

```bash
# Terminal 1: Quote Generator
python generators/quote_generator.py --local --duration 600

# Terminal 2: Order Generator
python generators/order_generator.py --local --duration 600 --rate 100

# Terminal 3: Fill Generator
python generators/fill_generator.py --local --duration 600 --routing-mode best
```

### Start Spark Jobs

In separate terminals:

```bash
# Terminal 4: NBBO Calculator
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_jobs/nbbo_calculator.py \
  --kafka-brokers localhost:9092 \
  --checkpoint-location /tmp/checkpoints/nbbo \
  --local

# Terminal 5: Metrics Calculator
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_jobs/metrics_calculator.py \
  --kafka-brokers localhost:9092 \
  --checkpoint-location /tmp/checkpoints/metrics \
  --local

# Terminal 6: Summary Aggregator
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_jobs/summary_aggregator.py \
  --kafka-brokers localhost:9092 \
  --checkpoint-location /tmp/checkpoints/summaries \
  --local
```

## Observing the System

### 1. View Kafka Topics

Access Kafka UI at http://localhost:8080

Navigate to Topics to see:
- `quotes.v1`: Real-time quotes from 5 venues
- `orders.v1`: Customer orders
- `fills.v1`: Executed trades
- `nbbo.v1`: Computed best bid/offer
- `bexec.metrics.v1`: Per-fill execution quality metrics
- `bexec.summaries.v1`: Aggregated venue performance
- `bexec.alerts.v1`: Quality degradation alerts

### 2. Consume Metrics

```bash
# View NBBO
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic nbbo.v1 \
  --from-beginning \
  --max-messages 10

# View execution metrics
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.metrics.v1 \
  --from-beginning \
  --max-messages 10

# View summaries
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.summaries.v1 \
  --from-beginning
```

### 3. Query DynamoDB (AWS Only)

```bash
# Get recent summaries for AAPL on NASDAQ
aws dynamodb query \
  --table-name bestex-demo-summaries \
  --key-condition-expression "pk = :pk" \
  --expression-attribute-values '{":pk":{"S":"XNAS#AAPL"}}' \
  --limit 10 \
  --scan-index-forward false

# Query by symbol across all venues
aws dynamodb query \
  --table-name bestex-demo-summaries \
  --index-name symbol-index \
  --key-condition-expression "symbol = :symbol" \
  --expression-attribute-values '{":symbol":{"S":"AAPL"}}' \
  --limit 20
```

### 4. View CloudWatch Dashboard (AWS Only)

Navigate to CloudWatch console:
```
https://console.aws.amazon.com/cloudwatch/home?region=us-east-1#dashboards:name=bestex-demo-dashboard
```

Widgets show:
- NBBO spread over time
- Effective spread by venue
- Price improvement rate
- Fill count per venue
- Alert timeline

## Demo Scenarios

### Scenario 1: Normal Operation (Best Routing)

**Setup**: Routing mode = "best"

**Expected Results**:
- Effective spread: 1-3 basis points
- Price improvement rate: 40-60%
- At-or-better rate: 85-95%
- No alerts

**Observation**:
```bash
# Watch metrics
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.metrics.v1 | \
  jq '{symbol, venue, effective_spread_bps, price_improvement}'
```

You should see:
- Most fills have small effective spreads
- Many fills have positive price improvement
- Metrics are consistent across venues

### Scenario 2: Degraded Routing (Bad Mode)

**Setup**: Switch to bad routing mode

For local:
```bash
# Stop fill generator (Ctrl+C)
# Restart with bad mode
python generators/fill_generator.py --local --routing-mode bad
```

For AWS:
```bash
# Update Terraform variable
echo 'routing_mode = "bad"' >> terraform/terraform.tfvars
cd terraform && terraform apply
```

**Expected Results**:
- Effective spread: 5-10 basis points (worse)
- Price improvement rate: 10-20% (lower)
- At-or-better rate: 50-70% (lower)
- Alerts triggered

**Observation**:
```bash
# Watch for alerts
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.alerts.v1
```

You should see alerts like:
```json
{
  "alert_type": "HIGH_EFFECTIVE_SPREAD",
  "venue": "EDGX",
  "symbol": "AAPL",
  "avg_effective_spread_bps": 7.5,
  "threshold": 5.0,
  "window_start": 1710000000000,
  "ts": 1710000060000
}
```

### Scenario 3: Realized Spread Analysis

**Purpose**: Observe whether executions were favorable compared to subsequent price movement.

**Observation**:
```bash
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.metrics.v1 | \
  jq '{symbol, side, exec_price, effective_spread_bps, realized_spread_bps}'
```

**Interpretation**:
- If `realized_spread_bps < effective_spread_bps`: Market moved favorably
- If `realized_spread_bps > effective_spread_bps`: Adverse selection occurred

### Scenario 4: Venue Comparison

**Purpose**: Compare execution quality across venues.

**Query DynamoDB** (AWS):
```python
import boto3
from decimal import Decimal

dynamodb = boto3.resource('dynamodb')
table = dynamodb.Table('bestex-demo-summaries')

# Get latest summary for each venue for AAPL
for venue in ['XNAS', 'XNYS', 'BATS', 'EDGX', 'IEX']:
    response = table.query(
        KeyConditionExpression='pk = :pk',
        ExpressionAttributeValues={':pk': f'{venue}#AAPL'},
        ScanIndexForward=False,
        Limit=1
    )
    
    if response['Items']:
        item = response['Items'][0]
        print(f"\n{venue}:")
        print(f"  Avg Effective Spread: {item['avg_effective_spread_bps']:.2f} bps")
        print(f"  Price Improvement Rate: {item['pct_price_improved']:.1%}")
        print(f"  Fill Count: {item['num_fills']}")
```

## Interactive Analysis

### Python Analysis Script

```python
# analysis/analyze_metrics.py
from kafka import KafkaConsumer
import json
import pandas as pd

consumer = KafkaConsumer(
    'bexec.metrics.v1',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    consumer_timeout_ms=10000
)

metrics = []
for message in consumer:
    metrics.append(message.value)

df = pd.DataFrame(metrics)

# Summary statistics
print("\nEffective Spread by Venue:")
print(df.groupby('venue')['effective_spread_bps'].describe())

print("\nPrice Improvement Rate by Venue:")
print(df.groupby('venue')['price_improvement'].apply(lambda x: (x > 0).mean()))

print("\nAt-or-Better Rate by Venue:")
print(df.groupby('venue')['price_improvement'].apply(lambda x: (x >= 0).mean()))
```

Run:
```bash
python analysis/analyze_metrics.py
```

## Stopping the Demo

### Local

```bash
# Stop generators (Ctrl+C in each terminal)
# Stop Spark jobs (Ctrl+C in each terminal)
# Stop Kafka
docker-compose down
```

### AWS

```bash
# Stop generators
curl -X POST $API_ENDPOINT/control/stop

# Stop EMR jobs
python scripts/stop_emr_jobs.py

# Optionally destroy infrastructure
cd terraform
terraform destroy
```

## Next Steps

Continue to:
- [Observability](07-observability.md) - Deep dive into monitoring
- [Student Exercises](08-exercises.md) - Hands-on learning activities
- [Troubleshooting](09-troubleshooting.md) - Common issues and solutions
