# What is NBBO?

## Definition

**NBBO** stands for **National Best Bid and Offer**. It represents:
- **NBB (National Best Bid)**: The highest bid price across all exchanges
- **NBO (National Best Offer)**: The lowest ask (offer) price across all exchanges

The NBBO is the best available price at which you can buy or sell a security at any given moment.

## Why NBBO Matters

Under SEC Regulation NMS (National Market System), exchanges must:
1. Protect the NBBO (cannot trade through it)
2. Display their best quotes
3. Provide access to those quotes

For broker-dealers, the NBBO at the time of order receipt represents the "prevailing market conditions" referenced in FINRA Rule 5310.

## Example

Suppose we have quotes for AAPL across multiple venues:

| Venue | Bid | Ask |
|-------|-----|-----|
| NASDAQ | $185.09 | $185.11 |
| NYSE | $185.08 | $185.12 |
| BATS | $185.09 | $185.13 |
| EDGX | $185.07 | $185.11 |
| IEX | $185.08 | $185.14 |

The NBBO is:
- **NBB**: $185.09 (highest bid, from NASDAQ or BATS)
- **NBO**: $185.11 (lowest ask, from NASDAQ or EDGX)
- **Midpoint**: $185.10 (average of NBB and NBO)

## Computing NBBO in Real-Time

### Challenge: Event Time vs. Processing Time

Market data arrives with timestamps, but may be processed later due to:
- Network latency
- Processing delays
- Out-of-order delivery

We must use **event-time processing** to compute the correct NBBO as it existed at each moment in market time, not when we processed the data.

### Our Approach

```mermaid
graph LR
    Q1[Quote: NASDAQ<br/>185.09/185.11<br/>t=1000] --> AGG[Aggregate<br/>by Symbol]
    Q2[Quote: NYSE<br/>185.08/185.12<br/>t=1001] --> AGG
    Q3[Quote: BATS<br/>185.09/185.13<br/>t=1002] --> AGG
    AGG --> NBBO[NBBO: AAPL<br/>185.09/185.11<br/>t=1002]
```

We use Spark Structured Streaming with:
1. **Watermarks**: Handle late-arriving quotes
2. **Windowing**: Group quotes by time intervals
3. **Aggregation**: Select max(bid) and min(ask) per symbol

### Spark SQL Implementation

```sql
SELECT 
    symbol,
    MAX(bid) as nbb,
    MIN(ask) as nbo,
    (MAX(bid) + MIN(ask)) / 2 as mid,
    window.end as ts
FROM quotes
GROUP BY symbol, window(ts, '100 milliseconds')
```

## NBBO Snapshot for Order Evaluation

When an order arrives, we need the NBBO "as of" that moment. This requires a **temporal join**:

```mermaid
sequenceDiagram
    participant O as Order Stream
    participant N as NBBO Stream
    participant M as Metrics
    
    O->>M: Order: BUY AAPL @ t=1500
    N->>M: NBBO: 185.09/185.11 @ t=1499
    M->>M: Join: Use NBBO at t=1499<br/>for order at t=1500
    M->>M: Compute metrics
```

### Join Strategy

We use a **stream-stream join** with:
- **Time window**: Join orders to NBBO within ±1 second
- **Watermark**: Allow 5 seconds for late data
- **Event time**: Use order timestamp and NBBO timestamp

```python
orders_with_nbbo = orders.join(
    nbbo,
    expr("""
        orders.symbol = nbbo.symbol AND
        orders.ts >= nbbo.ts AND
        orders.ts < nbbo.ts + interval 1 second
    """),
    "leftOuter"
)
```

## NBBO Challenges in Practice

### 1. Quote Flickering

Quotes can change rapidly (microseconds). Which NBBO do we use?
- **Industry standard**: NBBO at time of order receipt
- **Alternative**: NBBO at time of routing decision

### 2. Locked/Crossed Markets

Sometimes NBB ≥ NBO (locked or crossed market). This can happen due to:
- Latency in quote dissemination
- Exchange fees and rebates
- Regulatory exceptions

Our system flags these as anomalies.

### 3. Odd Lots

NBBO traditionally only includes round lots (100 shares). Recent regulations require odd-lot quotes to be considered for retail orders.

Our simplified system treats all quotes equally.

### 4. Protected vs. Non-Protected Quotes

Regulation NMS only protects quotes from certain exchanges. We simplify by treating all venues equally.

## Midpoint as Benchmark

The **midpoint** (average of NBB and NBO) is commonly used as a benchmark because:
- It represents the "fair value" between buyers and sellers
- It's symmetric for buys and sells
- It's the basis for effective spread calculation

## Visualizing NBBO Over Time

```mermaid
graph TD
    subgraph "t=1000ms"
        Q1[NASDAQ: 185.09/185.11]
        Q2[NYSE: 185.08/185.12]
        N1[NBBO: 185.09/185.11]
    end
    
    subgraph "t=1100ms"
        Q3[NASDAQ: 185.10/185.12]
        Q4[NYSE: 185.08/185.12]
        N2[NBBO: 185.10/185.12]
    end
    
    Q1 --> N1
    Q2 --> N1
    Q3 --> N2
    Q4 --> N2
```

The NBBO changes as quotes update. Our system maintains a time-series of NBBO values for accurate historical analysis.

## Implementation in This System

Our NBBO calculator:
1. Consumes `quotes.v1` topic
2. Groups by symbol and time window
3. Computes max(bid) and min(ask)
4. Produces `nbbo.v1` topic
5. Handles late quotes with watermarks
6. Logs anomalies (locked/crossed markets)

See `spark_jobs/nbbo_calculator.py` for full implementation.

## Next Steps

Continue to [Best Execution Metrics & Math](03-bestex-metrics-math.md) to learn how we use NBBO to measure execution quality.
