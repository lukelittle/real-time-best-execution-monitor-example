# Real-Time Best Execution Measurement System

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

> **Educational Implementation of FINRA Rule 5310 Best Execution Monitoring**
> 
> A streaming analytics system demonstrating real-time execution quality measurement using AWS serverless architecture (MSK Serverless + EMR Serverless) with Apache Kafka and Spark Structured Streaming.

## 🎓 Purpose

This repository is designed for graduate CS students at UNC Charlotte to learn:
- Event-time stream processing with Apache Spark Structured Streaming
- Streaming joins and watermark management
- Financial market microstructure concepts (NBBO, execution quality)
- AWS serverless data engineering patterns
- Infrastructure as Code with Terraform

## ⚠️ Important Disclaimers

- **Educational Use Only**: This is a teaching tool with synthetic data
- **Not Legal Advice**: Does not constitute compliance guidance
- **Not Production-Ready**: Simplified for learning; real broker systems require additional controls
- **No Real Trading**: Does not connect to actual markets or execute real trades

## 🏗️ Architecture Overview

```mermaid
graph TB
    subgraph "Data Generation"
        QG[Quote Generator<br/>Lambda]
        OG[Order Generator<br/>Lambda]
        FG[Fill Generator<br/>Lambda]
    end
    
    subgraph "Amazon MSK Serverless"
        QT[quotes.v1]
        OT[orders.v1]
        FT[fills.v1]
        NT[nbbo.v1]
        MT[bexec.metrics.v1]
        ST[bexec.summaries.v1]
        AT[bexec.alerts.v1]
        AUD[audit.v1]
    end
    
    subgraph "EMR Serverless Spark"
        NJ[NBBO Calculator]
        MJ[Metrics Calculator]
        SJ[Summary Aggregator]
    end
    
    subgraph "Storage & Query"
        S3[(S3 Metrics)]
        DDB[(DynamoDB<br/>Summaries)]
    end
    
    subgraph "Observability"
        CW[CloudWatch<br/>Dashboards]
    end
    
    QG --> QT
    OG --> OT
    FG --> FT
    
    QT --> NJ
    NJ --> NT
    
    NT --> MJ
    OT --> MJ
    FT --> MJ
    MJ --> MT
    MJ --> AT
    
    MT --> SJ
    SJ --> ST
    
    ST --> DDB
    MT --> S3
    AT --> CW
```

## 📚 Documentation

Start here:
1. [Overview](docs/00-overview.md)
2. [FINRA 5310 Context](docs/01-finra-5310-context.md)
3. [What is NBBO?](docs/02-what-is-nbbo.md)
4. [Best Execution Metrics & Math](docs/03-bestex-metrics-math.md)
5. [Architecture Deep Dive](docs/04-architecture.md)
6. [Deploy to AWS](docs/05-deploy-aws.md)
7. [Run the Demo](docs/06-run-demo.md)
8. [Observability](docs/07-observability.md)
9. [Student Exercises](docs/08-exercises.md)
10. [Troubleshooting](docs/09-troubleshooting.md)
11. [Cost & Cleanup](docs/10-cost-and-cleanup.md)

## 🚀 Quick Start

### Prerequisites

- AWS Account with appropriate permissions
- Terraform >= 1.5
- Python 3.11+
- Docker & Docker Compose (for local mode)
- AWS CLI configured

### Deploy to AWS

```bash
cd terraform
terraform init
terraform plan -var="prefix=bestex-demo" -var="region=us-east-1"
terraform apply -var="prefix=bestex-demo" -var="region=us-east-1"
```

### Run Locally

```bash
docker-compose up -d
python scripts/setup_local_topics.py
python generators/quote_generator.py --local &
python generators/order_generator.py --local &
python generators/fill_generator.py --local &
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_jobs/nbbo_calculator.py --local
```

## 📊 Key Metrics Computed

- **NBBO (National Best Bid and Offer)**: Highest bid and lowest ask across all venues
- **Effective Spread**: Measures execution price vs. midpoint at order time
- **Realized Spread**: Measures execution price vs. midpoint after time horizon T
- **Price Improvement**: Execution inside the NBBO
- **Venue Performance**: Aggregated quality metrics per routing destination

## 🎯 Learning Objectives

After completing this workshop, students will understand:
- How streaming joins work with event-time semantics
- Watermark management for late data handling
- Financial market microstructure and execution quality
- Serverless data pipeline design patterns
- Cost optimization for streaming workloads

## 📖 Blog Post

See [blog/posts/real-time-best-execution-finra-5310.md](blog/posts/real-time-best-execution-finra-5310.md) for an in-depth explanation of Best Execution concepts, NBBO, and the mathematics behind execution quality metrics.

## 💰 Cost Estimates

**Low-cost mode** (development): ~$50-100/month
- MSK Serverless: Pay per GB ingress/egress
- EMR Serverless: Pay per vCPU-hour and GB-hour
- Lambda: Minimal with low invocation rates
- DynamoDB: On-demand pricing
- S3: Minimal storage costs

See [docs/10-cost-and-cleanup.md](docs/10-cost-and-cleanup.md) for detailed breakdown.

## 🤝 Contributing

This is an educational project. Contributions welcome:
- Additional exercises
- Improved documentation
- Bug fixes
- Performance optimizations

## 📄 License

MIT License - see [LICENSE](LICENSE) file.

## 🙏 Acknowledgments

- FINRA for regulatory guidance and public documentation
- UNC Charlotte CS Department
- Apache Spark and Kafka communities

## 📚 References

- [FINRA Rule 5310 (Best Execution)](https://www.finra.org/rules-guidance/rulebooks/finra-rules/5310)
- [FINRA Annual Regulatory Oversight Report](https://www.finra.org/rules-guidance/guidance/reports/annual-regulatory-oversight-report)
- [SEC Regulation NMS](https://www.sec.gov/rules/final/34-51808.pdf)
