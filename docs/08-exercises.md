# Student Exercises

These hands-on exercises help you understand streaming joins, event-time processing, and execution quality measurement.

## Exercise 1: Modify Realized Spread Horizon

**Objective**: Understand how time horizon affects realized spread calculation.

**Task**: Change the realized spread horizon from 5 seconds to 1 second and 30 seconds.

**Steps**:

1. Modify `terraform/terraform.tfvars`:
```hcl
realized_spread_horizon_seconds = 1  # or 30
```

2. Apply changes:
```bash
cd terraform && terraform apply
```

3. Restart metrics calculator job

4. Compare results:
```bash
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.metrics.v1 | \
  jq '{symbol, effective_spread_bps, realized_spread_bps}'
```

**Questions**:
- How does realized spread differ between 1s, 5s, and 30s horizons?
- Which horizon shows more adverse selection?
- Why might longer horizons show different patterns?

**Expected Learning**:
- Short horizons (1s): Capture immediate price impact
- Medium horizons (5s): Industry standard, balances noise and signal
- Long horizons (30s): Capture longer-term price discovery

## Exercise 2: Handle Partial Fills

**Objective**: Implement order-level metrics for orders filled in multiple pieces.

**Task**: Modify metrics calculator to aggregate partial fills per order.

**Current Behavior**: Each fill generates independent metrics.

**Desired Behavior**: Compute weighted average metrics per order.

**Implementation Hints**:

```python
# In metrics_calculator.py

# Group fills by order_id
order_metrics = fill_metrics.groupBy("order_id").agg(
    F.sum(F.col("effective_spread") * F.col("exec_qty")).alias("total_es_dollars"),
    F.sum("exec_qty").alias("total_qty"),
    F.first("symbol").alias("symbol"),
    F.first("side").alias("side"),
    F.min("ts").alias("first_fill_ts"),
    F.max("ts").alias("last_fill_ts"),
    F.count("*").alias("num_fills")
)

# Compute weighted average
order_metrics = order_metrics.withColumn(
    "avg_effective_spread",
    F.col("total_es_dollars") / F.col("total_qty")
)

order_metrics = order_metrics.withColumn(
    "avg_effective_spread_bps",
    10000 * F.col("avg_effective_spread") / F.col("mid_at_order")
)
```

**Questions**:
- How do partial fills affect execution quality measurement?
- Should we measure quality per fill or per order?
- How does fill time impact metrics (first fill vs. last fill)?

## Exercise 3: Add Order Type Analysis

**Objective**: Compare execution quality for market vs. limit orders.

**Task**: Add order type to metrics and compute separate summaries.

**Steps**:

1. Modify metrics calculator to include order type:
```python
metrics = metrics.withColumn("order_type", orders_df.order_type)
```

2. Modify summary aggregator to group by order type:
```python
summaries = metrics.groupBy(
    window(col("event_time"), "1 minute"),
    col("venue"),
    col("symbol"),
    col("order_type")  # Add this
).agg(...)
```

3. Update DynamoDB schema to include order type in partition key

**Questions**:
- Do market orders have better or worse execution quality?
- Why might limit orders show different patterns?
- How does order type affect price improvement?

**Expected Results**:
- Market orders: Higher fill rate, potentially wider spreads
- Limit orders: Better prices when filled, lower fill rate

## Exercise 4: Implement Late Quote Handling

**Objective**: Understand watermark behavior with late-arriving data.

**Task**: Inject late quotes and observe how watermarks handle them.

**Steps**:

1. Modify quote generator to occasionally send late quotes:
```python
# In quote_generator.py
if random.random() < 0.05:  # 5% of quotes are late
    quote["ts"] = int((time.time() - 10) * 1000)  # 10 seconds late
```

2. Observe NBBO calculator logs for late data warnings

3. Experiment with different watermark delays:
```python
# In nbbo_calculator.py
quotes_with_watermark = quotes_df.withWatermark("event_time", "10 seconds")  # Increase from 5s
```

**Questions**:
- What happens to late quotes beyond the watermark?
- How does watermark delay affect latency vs. accuracy?
- What's the right watermark for production systems?

**Expected Learning**:
- Watermarks trade off latency and completeness
- Late data beyond watermark is dropped
- Watermark should be set based on SLA and data characteristics

## Exercise 5: Add Routing Mode Comparison

**Objective**: Quantify the impact of routing decisions on execution quality.

**Task**: Run system in both "best" and "bad" routing modes and compare metrics.

**Steps**:

1. Run in "best" mode for 10 minutes:
```bash
python generators/fill_generator.py --local --routing-mode best --duration 600
```

2. Collect metrics:
```bash
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.metrics.v1 \
  --from-beginning > metrics_best.json
```

3. Run in "bad" mode for 10 minutes:
```bash
python generators/fill_generator.py --local --routing-mode bad --duration 600
```

4. Collect metrics:
```bash
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bexec.metrics.v1 \
  --from-beginning > metrics_bad.json
```

5. Analyze with Python:
```python
import json
import pandas as pd

# Load metrics
with open('metrics_best.json') as f:
    best = [json.loads(line) for line in f]
with open('metrics_bad.json') as f:
    bad = [json.loads(line) for line in f]

df_best = pd.DataFrame(best)
df_bad = pd.DataFrame(bad)

# Compare
print("Best Routing:")
print(f"  Avg Effective Spread: {df_best['effective_spread_bps'].mean():.2f} bps")
print(f"  Price Improvement Rate: {(df_best['price_improvement'] > 0).mean():.1%}")

print("\nBad Routing:")
print(f"  Avg Effective Spread: {df_bad['effective_spread_bps'].mean():.2f} bps")
print(f"  Price Improvement Rate: {(df_bad['price_improvement'] > 0).mean():.1%}")

print("\nDifference:")
print(f"  Effective Spread: {df_bad['effective_spread_bps'].mean() - df_best['effective_spread_bps'].mean():.2f} bps worse")
```

**Questions**:
- How much worse is "bad" routing quantitatively?
- Which venues are most affected?
- At what threshold should alerts fire?

## Exercise 6: Implement Symbol-Specific Thresholds

**Objective**: Recognize that execution quality varies by symbol characteristics.

**Task**: Set different alert thresholds for high-volume vs. low-volume stocks.

**Rationale**:
- High-volume stocks (AAPL, MSFT): Tight spreads, expect <2 bps
- Lower-volume stocks: Wider spreads, expect <10 bps

**Implementation**:

```python
# In summary_aggregator.py

# Define thresholds by symbol
THRESHOLDS = {
    "AAPL": 2.0,
    "MSFT": 2.0,
    "GOOGL": 3.0,
    "AMZN": 3.0,
    "TSLA": 5.0,  # More volatile
    "NVDA": 4.0,
    "META": 3.0,
    "JPM": 4.0,
    "V": 3.0,
    "WMT": 4.0
}

# Apply symbol-specific threshold
summaries = summaries.withColumn(
    "threshold",
    F.when(F.col("symbol") == "AAPL", 2.0)
     .when(F.col("symbol") == "MSFT", 2.0)
     .when(F.col("symbol") == "TSLA", 5.0)
     .otherwise(3.0)
)

# Alert if exceeds threshold
alerts = summaries.filter(
    F.col("avg_effective_spread_bps") > F.col("threshold")
)
```

**Questions**:
- How should thresholds be determined?
- Should thresholds adapt over time?
- How do market conditions affect appropriate thresholds?

## Exercise 7: Add Venue Latency Measurement

**Objective**: Measure time from order to fill per venue.

**Task**: Compute fill latency and correlate with execution quality.

**Implementation**:

```python
# Join orders and fills on order_id
fills_with_orders = fills.join(orders, "order_id")

# Compute latency
fills_with_orders = fills_with_orders.withColumn(
    "fill_latency_ms",
    F.col("fill_ts") - F.col("order_ts")
)

# Aggregate by venue
latency_by_venue = fills_with_orders.groupBy("venue").agg(
    F.avg("fill_latency_ms").alias("avg_latency_ms"),
    F.percentile_approx("fill_latency_ms", 0.5).alias("p50_latency_ms"),
    F.percentile_approx("fill_latency_ms", 0.95).alias("p95_latency_ms")
)
```

**Questions**:
- Is there a correlation between latency and execution quality?
- Do faster venues provide better prices?
- How should latency factor into routing decisions?

## Exercise 8: Implement Locked/Crossed Market Detection

**Objective**: Identify and handle anomalous market conditions.

**Task**: Detect when NBB ≥ NBO and analyze impact on metrics.

**Implementation**:

```python
# In nbbo_calculator.py
nbbo = nbbo.withColumn(
    "is_locked",
    F.col("nbb") == F.col("nbo")
)

nbbo = nbbo.withColumn(
    "is_crossed",
    F.col("nbb") > F.col("nbo")
)

# Log anomalies
anomalies = nbbo.filter(
    F.col("is_locked") | F.col("is_crossed")
)

anomalies.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()
```

**Questions**:
- How often do locked/crossed markets occur?
- What causes these conditions?
- How should metrics be computed during locked/crossed markets?

## Bonus Exercise: Build a Real-Time Dashboard

**Objective**: Create a web dashboard showing live execution quality metrics.

**Technologies**: Flask + WebSockets + Chart.js

**Components**:

1. Kafka consumer that reads metrics
2. WebSocket server that pushes updates to browser
3. Frontend that displays charts

**Metrics to Display**:
- Effective spread by venue (line chart)
- Price improvement rate (gauge)
- Fill count (bar chart)
- Recent alerts (table)

This exercise combines streaming data with web technologies for real-time visualization.

## Submission Guidelines

For each exercise:

1. Document your changes (code diffs)
2. Provide sample output showing results
3. Answer the questions posed
4. Explain what you learned

## Grading Rubric

- **Implementation** (40%): Code works correctly
- **Analysis** (30%): Thoughtful answers to questions
- **Documentation** (20%): Clear explanation of approach
- **Insights** (10%): Novel observations or improvements

## Additional Challenges

For advanced students:

1. Implement multi-leg order support (e.g., options spreads)
2. Add machine learning for routing optimization
3. Implement transaction cost analysis (TCA) reporting
4. Build a backtesting framework for routing strategies
5. Add support for international markets with different NBBO rules
