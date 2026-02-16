# Overview: Real-Time Best Execution Measurement

## What This System Does

This repository implements a real-time streaming analytics system that measures execution quality for securities trades. It demonstrates how broker-dealers might monitor compliance with FINRA Rule 5310 (Best Execution) using modern cloud-native streaming architectures.

## The Problem

When you place an order to buy or sell a stock, your broker must seek the best available price across multiple trading venues (exchanges). FINRA Rule 5310 requires broker-dealers to use "reasonable diligence" to determine the best market and execute orders such that the price is "as favorable as possible under prevailing market conditions."

But how do you measure "best"? And how do you do it in real-time across thousands of orders per second?

## Our Solution

We build a streaming data pipeline that:

1. **Ingests market data** from multiple venues (NASDAQ, NYSE, BATS, EDGX, IEX)
2. **Computes NBBO** (National Best Bid and Offer) in real-time
3. **Captures orders and fills** as they occur
4. **Measures execution quality** using industry-standard metrics
5. **Aggregates and alerts** on venue performance
6. **Provides audit trails** for regulatory review

## Key Components

### Data Streams (Kafka Topics)

- `quotes.v1`: Real-time bid/ask quotes from each venue
- `orders.v1`: Customer orders as received
- `fills.v1`: Executed trades
- `nbbo.v1`: Computed best bid/offer across all venues
- `bexec.metrics.v1`: Per-fill execution quality metrics
- `bexec.summaries.v1`: Aggregated venue performance
- `bexec.alerts.v1`: Quality degradation alerts
- `audit.v1`: Audit trail events

### Processing Jobs (Spark Structured Streaming)

1. **NBBO Calculator**: Consumes quotes from all venues, computes highest bid and lowest ask
2. **Metrics Calculator**: Joins orders, fills, and NBBO to compute execution quality
3. **Summary Aggregator**: Produces periodic rollups per venue and symbol

### Infrastructure (AWS Serverless)

- **Amazon MSK Serverless**: Managed Kafka without cluster sizing
- **EMR Serverless**: Spark jobs without managing clusters
- **Lambda**: Data generators and utilities
- **API Gateway**: Control plane for starting/stopping generators
- **DynamoDB**: Queryable summaries
- **S3**: Metric storage and Spark artifacts
- **CloudWatch**: Logs, metrics, and dashboards

## Why Serverless?

Traditional streaming architectures require always-on Kafka and Spark clusters, which:
- Cost money even when idle
- Require capacity planning and tuning
- Need operational expertise to maintain

Serverless alternatives:
- Scale to zero when not in use
- Scale automatically with load
- Reduce operational burden
- Better for educational/demo environments

## Learning Path

This workshop is structured for graduate CS students with basic knowledge of:
- Distributed systems
- SQL and data processing
- Python programming
- Cloud computing concepts

You'll learn:
1. Financial market microstructure basics
2. Event-time stream processing
3. Streaming joins and watermarks
4. Serverless data engineering patterns
5. Infrastructure as Code with Terraform

## What This Is NOT

- **Not a trading system**: No real market connectivity
- **Not compliance software**: Simplified for education
- **Not legal advice**: Consult qualified professionals
- **Not production-ready**: Missing many real-world requirements

## Next Steps

Continue to:
- [FINRA 5310 Context](01-finra-5310-context.md) - Understand the regulatory requirement
- [What is NBBO?](02-what-is-nbbo.md) - Learn about the National Best Bid and Offer
- [Best Execution Metrics](03-bestex-metrics-math.md) - Dive into the mathematics
