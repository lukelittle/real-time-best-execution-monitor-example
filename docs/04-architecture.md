# Architecture Deep Dive

## System Architecture

```mermaid
graph TB
    subgraph "Control Plane"
        API[API Gateway<br/>HTTP API]
        CTL[Control Lambda<br/>Start/Stop Generators]
    end
    
    subgraph "Data Generation Layer"
        QG[Quote Generator<br/>Lambda]
        OG[Order Generator<br/>Lambda]
        FG[Fill Generator<br/>Lambda]
    end
    
    subgraph "Message Bus - Amazon MSK Serverless"
        direction LR
        QT[quotes.v1]
        OT[orders.v1]
        FT[fills.v1]
        NT[nbbo.v1]
        MT[bexec.metrics.v1]
        ST[bexec.summaries.v1]
        AT[bexec.alerts.v1]
        AUD[audit.v1]
    end
    
    subgraph "Stream Processing - EMR Serverless"
        NJ[NBBO Calculator<br/>Spark Job]
        MJ[Metrics Calculator<br/>Spark Job]
        SJ[Summary Aggregator<br/>Spark Job]
    end
    
    subgraph "Storage Layer"
        S3[S3 Bucket<br/>Metrics Archive]
        DDB[DynamoDB<br/>Summaries Table]
    end
    
    subgraph "Observability"
        CW[CloudWatch<br/>Logs & Metrics]
        DASH[CloudWatch<br/>Dashboard]
    end
    
    API --> CTL
    CTL --> QG
    CTL --> OG
    CTL --> FG
    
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
    
    MT --> S3
    ST --> DDB
    AT --> CW
    
    NJ --> CW
    MJ --> CW
    SJ --> CW
    
    CW --> DASH
```

## Data Flow

### 1. Quote Ingestion and NBBO Calculation

```mermaid
sequenceDiagram
    participant QG as Quote Generator
    participant QT as quotes.v1
    participant NJ as NBBO Calculator
    participant NT as nbbo.v1
    
    loop Every 100ms per venue
        QG->>QT: Publish quote<br/>{venue, symbol, bid, ask, ts}
    end
    
    NJ->>QT: Consume quotes
    NJ->>NJ: Group by symbol, window
    NJ->>NJ: Compute max(bid), min(ask)
    NJ->>NT: Publish NBBO<br/>{symbol, nbb, nbo, mid, ts}
```

### 2. Order and Fill Processing

```mermaid
sequenceDiagram
    participant OG as Order Generator
    participant OT as orders.v1
    participant FG as Fill Generator
    participant FT as fills.v1
    participant MJ as Metrics Calculator
    participant NT as nbbo.v1
    participant MT as bexec.metrics.v1
    
    OG->>OT: Publish order<br/>{order_id, symbol, side, qty, ts}
    FG->>OT: Consume order
    FG->>NT: Read current NBBO
    FG->>FG: Simulate execution
    FG->>FT: Publish fill<br/>{fill_id, order_id, exec_price, venue, ts}
    
    MJ->>OT: Consume orders
    MJ->>FT: Consume fills
    MJ->>NT: Consume NBBO
    MJ->>MJ: Join order + fill + NBBO
    MJ->>MJ: Compute metrics
    MJ->>MT: Publish metrics<br/>{effective_spread, price_improvement, ...}
```

### 3. Aggregation and Alerting

```mermaid
sequenceDiagram
    participant MT as bexec.metrics.v1
    participant SJ as Summary Aggregator
    participant ST as bexec.summaries.v1
    participant AT as bexec.alerts.v1
    participant DDB as DynamoDB
    participant CW as CloudWatch
    
    SJ->>MT: Consume metrics
    SJ->>SJ: Window by 1 minute
    SJ->>SJ: Group by venue, symbol
    SJ->>SJ: Compute aggregates
    
    alt Quality degraded
        SJ->>AT: Publish alert
        AT->>CW: Log alert
    end
    
    SJ->>ST: Publish summary
    ST->>DDB: Write summary
```

## Component Details

### Amazon MSK Serverless

**Why MSK Serverless?**
- No cluster sizing or capacity planning
- Scales automatically with throughput
- Pay only for data ingress/egress
- Fully managed (no broker maintenance)

**Configuration:**
- 8 topics with retention policies
- Partition count: Auto-scaled by MSK
- Replication factor: 3 (managed)
- Compression: Snappy
- Retention: 7 days (configurable)

**Networking:**
- Deployed in private subnets
- VPC endpoints for Lambda access
- Security groups restrict access

### EMR Serverless

**Why EMR Serverless over Glue?**

| Feature | EMR Serverless | Glue Streaming |
|---------|----------------|----------------|
| Spark version | Latest (3.5+) | Older (3.3) |
| Startup time | ~30 seconds | ~5 minutes |
| Cost | Lower for intermittent | Higher minimum |
| Flexibility | Full Spark API | Limited |
| Monitoring | CloudWatch + Spark UI | CloudWatch only |

We chose EMR Serverless for:
- Better Spark version support
- Faster iteration during development
- More control over Spark configuration
- Better cost for demo/educational use

**Job Configuration:**
- Driver: 2 vCPU, 4 GB RAM
- Executors: 2 vCPU, 4 GB RAM each
- Auto-scaling: 1-10 executors
- Pre-initialized capacity: 1 executor (optional)

### Lambda Functions

**Quote Generator:**
- Runtime: Python 3.11
- Memory: 512 MB
- Timeout: 5 minutes
- Trigger: EventBridge (every 1 minute)
- Generates quotes for 5 venues × 10 symbols

**Order Generator:**
- Runtime: Python 3.11
- Memory: 512 MB
- Timeout: 5 minutes
- Trigger: EventBridge (every 1 minute)
- Generates 100-500 orders per invocation

**Fill Generator:**
- Runtime: Python 3.11
- Memory: 1024 MB
- Timeout: 5 minutes
- Trigger: EventBridge (every 30 seconds)
- Consumes orders, simulates fills

**Control Lambda:**
- Runtime: Python 3.11
- Memory: 256 MB
- Timeout: 30 seconds
- Trigger: API Gateway
- Enables/disables EventBridge rules

### DynamoDB

**Summaries Table:**
- Partition key: `venue#symbol` (e.g., "XNAS#AAPL")
- Sort key: `window_start` (timestamp)
- Billing: On-demand
- TTL: 30 days (optional)
- GSI: By symbol only (for cross-venue queries)

**Schema:**
```json
{
  "pk": "XNAS#AAPL",
  "sk": 1710000000000,
  "window_start": "2024-03-09T10:00:00Z",
  "window_end": "2024-03-09T10:01:00Z",
  "symbol": "AAPL",
  "venue": "XNAS",
  "num_fills": 1234,
  "avg_effective_spread_bps": 1.23,
  "avg_price_improvement": 0.005,
  "pct_price_improved": 0.45,
  "pct_at_nbbo_or_better": 0.89
}
```

### S3

**Bucket Structure:**
```
s3://bestex-demo-metrics/
├── spark-artifacts/
│   ├── nbbo_calculator.py
│   ├── metrics_calculator.py
│   └── summary_aggregator.py
├── metrics/
│   └── date=2024-03-09/
│       └── hour=10/
│           └── part-00000.parquet
└── checkpoints/
    ├── nbbo/
    ├── metrics/
    └── summaries/
```

### CloudWatch

**Log Groups:**
- `/aws/lambda/quote-generator`
- `/aws/lambda/order-generator`
- `/aws/lambda/fill-generator`
- `/aws/emr-serverless/applications/{app-id}/jobs/{job-id}`

**Metrics:**
- Custom namespace: `BestExecution`
- Metrics:
  - `EffectiveSpreadBps` (per venue, per symbol)
  - `PriceImprovementRate`
  - `FillCount`
  - `AlertCount`

**Dashboard:**
- NBBO spread over time
- Effective spread by venue
- Price improvement rate
- Alert timeline
- Processing lag

## Event-Time Processing

### Watermarks

We use watermarks to handle late-arriving data:

```python
quotes_with_watermark = quotes \
    .withWatermark("ts", "5 seconds")
```

**Watermark Strategy:**
- 5 seconds for quotes (allows network latency)
- 10 seconds for orders (allows processing delays)
- 15 seconds for fills (allows execution delays)

### Stream-Stream Joins

**Challenge:** Join orders to NBBO "as of" order time.

**Solution:** Time-bounded stream-stream join:

```python
orders_with_nbbo = orders \
    .withWatermark("order_ts", "10 seconds") \
    .join(
        nbbo.withWatermark("nbbo_ts", "5 seconds"),
        expr("""
            orders.symbol = nbbo.symbol AND
            nbbo.nbbo_ts <= orders.order_ts AND
            nbbo.nbbo_ts > orders.order_ts - interval 1 second
        """)
    )
```

This finds the most recent NBBO within 1 second before the order.

### State Management

Spark maintains state for:
- Windowed aggregations (NBBO calculation)
- Stream-stream joins (order-NBBO join)
- Watermark tracking

State is checkpointed to S3 for fault tolerance.

## Networking Architecture

```mermaid
graph TB
    subgraph "VPC"
        subgraph "Public Subnets"
            NAT[NAT Gateway<br/>Optional]
        end
        
        subgraph "Private Subnets"
            MSK[MSK Serverless]
            LAMBDA[Lambda Functions]
            EMR[EMR Serverless]
        end
        
        subgraph "VPC Endpoints"
            S3EP[S3 Endpoint]
            DDBEP[DynamoDB Endpoint]
            CWEP[CloudWatch Logs Endpoint]
        end
    end
    
    IGW[Internet Gateway] --> NAT
    NAT --> LAMBDA
    NAT --> EMR
    
    LAMBDA --> MSK
    EMR --> MSK
    
    LAMBDA --> S3EP
    EMR --> S3EP
    
    LAMBDA --> DDBEP
    
    LAMBDA --> CWEP
    EMR --> CWEP
```

**Cost Optimization:**
- VPC endpoints eliminate NAT Gateway costs for AWS services
- `low_cost_mode=true` disables NAT Gateway entirely
- Lambdas and EMR jobs use VPC endpoints for S3, DynamoDB, CloudWatch

## Scaling Characteristics

### MSK Serverless
- Scales to 200 MB/s per partition automatically
- Partitions auto-scale based on throughput
- No manual intervention required

### EMR Serverless
- Executors scale from 1 to 10 based on backlog
- Pre-initialized capacity reduces cold start
- Scales to zero when no jobs running

### Lambda
- Concurrent executions: Up to account limit
- Each generator runs independently
- No coordination required

## Fault Tolerance

### Kafka
- Replication factor 3
- In-sync replicas (ISR) requirement
- Automatic leader election

### Spark
- Checkpointing to S3
- Exactly-once semantics with Kafka
- Automatic job restart on failure

### Lambda
- Automatic retries (2 attempts)
- Dead-letter queue for failed invocations
- CloudWatch alarms on error rate

## Security

### IAM Roles
- Least privilege per component
- Separate roles for:
  - Lambda execution
  - EMR job execution
  - MSK cluster access

### Network Security
- Security groups restrict traffic
- MSK only accessible from private subnets
- No public endpoints

### Data Encryption
- MSK: Encryption at rest and in transit
- S3: Server-side encryption (SSE-S3)
- DynamoDB: Encryption at rest

## Next Steps

Continue to [Deploy to AWS](05-deploy-aws.md) to provision this architecture with Terraform.
