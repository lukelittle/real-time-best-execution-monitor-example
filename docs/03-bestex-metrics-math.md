# Best Execution Metrics & Mathematics

## Overview

This document explains the mathematical formulas used to measure execution quality. These metrics are industry-standard and based on academic research in market microstructure.

## Core Concepts

### Direction Indicator

We define a direction indicator `d` based on order side:

```
d = +1  for BUY orders
d = -1  for SELL orders
```

This allows us to write symmetric formulas for both sides.

### Midpoint

The midpoint at time `t` is:

```
m(t) = (NBB(t) + NBO(t)) / 2
```

The midpoint represents the "fair value" between the best bid and best offer.

### Notation

- `p_exec`: Execution price (fill price)
- `m(t_order)`: Midpoint at order arrival time
- `m(t_order + T)`: Midpoint T seconds after order arrival
- `NBB(t)`: National Best Bid at time t
- `NBO(t)`: National Best Offer at time t
- `q`: Execution quantity

## Metric 1: Effective Spread

### Definition

The **effective spread** measures how far the execution price is from the midpoint at the time of order arrival. It captures the total cost of immediacy.

### Formula (Dollars)

```
ES = 2 × d × (p_exec - m(t_order))
```

### Formula (Basis Points)

```
ES_bps = 10,000 × ES / m(t_order)
```

One basis point (bp) = 0.01% = 0.0001

### Interpretation

- **ES > 0**: Execution was worse than midpoint (paid spread)
- **ES = 0**: Execution exactly at midpoint
- **ES < 0**: Execution was better than midpoint (received spread)

### Example: BUY Order

```
Order: BUY 100 shares
NBB(t_order) = $185.09
NBO(t_order) = $185.11
m(t_order) = $185.10
p_exec = $185.11

d = +1 (BUY)
ES = 2 × 1 × (185.11 - 185.10) = $0.02
ES_bps = 10,000 × 0.02 / 185.10 = 1.08 bps
```

The buyer paid the full spread (bought at the offer).

### Example: SELL Order

```
Order: SELL 100 shares
NBB(t_order) = $185.09
NBO(t_order) = $185.11
m(t_order) = $185.10
p_exec = $185.09

d = -1 (SELL)
ES = 2 × (-1) × (185.09 - 185.10) = $0.02
ES_bps = 10,000 × 0.02 / 185.10 = 1.08 bps
```

The seller paid the full spread (sold at the bid).

### Why the Factor of 2?

The factor of 2 makes the effective spread comparable to the quoted spread:

```
Quoted Spread = NBO - NBB = $185.11 - $185.09 = $0.02
```

Both the buyer and seller pay half the spread when trading at the quotes.

## Metric 2: Price Improvement

### Definition

**Price improvement** occurs when execution is better than the NBBO. It's the amount saved compared to trading at the NBBO.

### Formula

For BUY orders:
```
PI = NBO(t_order) - p_exec
```

For SELL orders:
```
PI = p_exec - NBB(t_order)
```

### Interpretation

- **PI > 0**: Execution was better than NBBO (price improvement)
- **PI = 0**: Execution at NBBO
- **PI < 0**: Execution was worse than NBBO (price disimprovement)

### Example: BUY with Price Improvement

```
Order: BUY 100 shares
NBO(t_order) = $185.11
p_exec = $185.105

PI = 185.11 - 185.105 = $0.005 per share
Total savings = 100 × $0.005 = $0.50
```

### Example: SELL with Price Improvement

```
Order: SELL 100 shares
NBB(t_order) = $185.09
p_exec = $185.095

PI = 185.095 - 185.09 = $0.005 per share
Total gain = 100 × $0.005 = $0.50
```

## Metric 3: Realized Spread

### Definition

The **realized spread** measures whether the execution price was favorable compared to where the market moved afterward. It separates the spread into:
1. **Adverse selection cost**: Market moved against you
2. **Liquidity provision profit**: Market moved in your favor

### Formula (Dollars)

```
RS = 2 × d × (p_exec - m(t_order + T))
```

Where `T` is the time horizon (typically 1, 5, or 30 seconds).

### Formula (Basis Points)

```
RS_bps = 10,000 × RS / m(t_order)
```

### Interpretation

- **RS > ES**: Market moved in your favor (good execution timing)
- **RS = ES**: Market didn't move
- **RS < ES**: Market moved against you (adverse selection)

### Example: BUY Order

```
Order: BUY 100 shares at t=1000
m(t_order) = $185.10
p_exec = $185.11
m(t_order + 5s) = $185.12

d = +1
ES = 2 × 1 × (185.11 - 185.10) = $0.02
RS = 2 × 1 × (185.11 - 185.12) = -$0.02

Interpretation: Market moved up after we bought.
We paid $0.02 spread but the stock gained $0.02,
so realized spread is negative (favorable).
```

### Relationship to Effective Spread

```
ES = RS + Adverse Selection Cost

If RS < ES: You experienced adverse selection
If RS > ES: You provided liquidity profitably
```

## Aggregated Metrics

### Venue-Level Averages

For a set of fills, we compute:

```
Avg ES = Σ(ES_i × q_i) / Σ(q_i)
```

Weighted by execution quantity to properly account for large vs. small fills.

### Price Improvement Rate

```
PI_rate = (# fills with PI > 0) / (# total fills)
```

### At-or-Better Rate

```
AtOrBetter_rate = (# fills with PI ≥ 0) / (# total fills)
```

## Implementation in Spark

### Per-Fill Metrics

```python
from pyspark.sql import functions as F

metrics = fills.join(orders, "order_id").join(nbbo, "symbol")

metrics = metrics.withColumn(
    "direction", 
    F.when(F.col("side") == "BUY", 1).otherwise(-1)
)

metrics = metrics.withColumn(
    "effective_spread",
    2 * F.col("direction") * (F.col("exec_price") - F.col("mid_at_order"))
)

metrics = metrics.withColumn(
    "effective_spread_bps",
    10000 * F.col("effective_spread") / F.col("mid_at_order")
)

metrics = metrics.withColumn(
    "price_improvement",
    F.when(
        F.col("side") == "BUY",
        F.col("nbo_at_order") - F.col("exec_price")
    ).otherwise(
        F.col("exec_price") - F.col("nbb_at_order")
    )
)
```

### Realized Spread (Requires Future Join)

```python
# Join to midpoint at t + T
future_mid = nbbo.withColumnRenamed("ts", "future_ts") \
                 .withColumnRenamed("mid", "future_mid")

metrics_with_realized = metrics.join(
    future_mid,
    (metrics.symbol == future_mid.symbol) &
    (future_mid.future_ts >= metrics.ts + F.expr("INTERVAL 5 SECONDS")) &
    (future_mid.future_ts < metrics.ts + F.expr("INTERVAL 6 SECONDS")),
    "left"
)

metrics_with_realized = metrics_with_realized.withColumn(
    "realized_spread",
    2 * F.col("direction") * (F.col("exec_price") - F.col("future_mid"))
)
```

## Handling Edge Cases

### Partial Fills

For orders filled in multiple pieces:

```python
order_metrics = fill_metrics.groupBy("order_id").agg(
    F.sum(F.col("effective_spread") * F.col("exec_qty")).alias("total_es_dollars"),
    F.sum("exec_qty").alias("total_qty")
)

order_metrics = order_metrics.withColumn(
    "avg_effective_spread",
    F.col("total_es_dollars") / F.col("total_qty")
)
```

### Missing NBBO

If NBBO is not available at order time (data gap):
- Flag the fill as "unmeasurable"
- Exclude from aggregates
- Log for investigation

### Locked/Crossed Markets

If NBB ≥ NBO:
- Flag as anomaly
- Use last valid NBBO
- Log for investigation

## Thresholds and Alerts

Typical alert thresholds:

```python
ALERT_THRESHOLDS = {
    "effective_spread_bps": 5.0,      # Alert if avg ES > 5 bps
    "price_improvement_rate": 0.30,    # Alert if PI rate < 30%
    "at_or_better_rate": 0.80,         # Alert if at-or-better < 80%
    "realized_spread_bps": 10.0        # Alert if avg RS > 10 bps
}
```

## Academic References

These metrics are based on research in market microstructure:

- Bessembinder, H. (2003). "Trade Execution Costs and Market Quality after Decimalization"
- Huang, R. D., & Stoll, H. R. (1996). "Dealer versus auction markets: A paired comparison of execution costs on NASDAQ and the NYSE"
- Boehmer, E. (2005). "Dimensions of execution quality: Recent evidence for US equity markets"

## Next Steps

Continue to [Architecture Deep Dive](04-architecture.md) to see how these metrics are computed in a streaming system.
