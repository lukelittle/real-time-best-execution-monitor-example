"""
Metrics Calculator - Spark Structured Streaming Job

Joins orders, fills, and NBBO to compute execution quality metrics:
- Effective spread
- Price improvement
- Realized spread (with configurable horizon)
"""

import sys
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, expr, to_json, struct, from_json, lit, current_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, IntegerType


# Schemas
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("symbol", StringType(), False),
    StructField("side", StringType(), False),
    StructField("order_type", StringType(), False),
    StructField("qty", IntegerType(), False),
    StructField("ts", LongType(), False)
])

FILL_SCHEMA = StructType([
    StructField("fill_id", StringType(), False),
    StructField("order_id", StringType(), False),
    StructField("symbol", StringType(), False),
    StructField("side", StringType(), False),
    StructField("exec_qty", IntegerType(), False),
    StructField("exec_price", DoubleType(), False),
    StructField("venue", StringType(), False),
    StructField("ts", LongType(), False)
])

NBBO_SCHEMA = StructType([
    StructField("symbol", StringType(), False),
    StructField("nbb", DoubleType(), False),
    StructField("nbo", DoubleType(), False),
    StructField("mid", DoubleType(), False),
    StructField("ts", LongType(), False),
    StructField("is_locked_or_crossed", StringType(), True)
])


def create_spark_session(app_name, local_mode=False):
    """Create Spark session."""
    builder = SparkSession.builder.appName(app_name)
    
    if local_mode:
        builder = builder.master("local[*]")
    else:
        builder = (builder
            .config("spark.sql.streaming.checkpointLocation", "s3://BUCKET/checkpoints/metrics/")
            .config("spark.sql.adaptive.enabled", "true"))
    
    return builder.getOrCreate()


def read_stream(spark, topic, schema, kafka_brokers, local_mode=False):
    """Read stream from Kafka topic."""
    options = {
        "kafka.bootstrap.servers": kafka_brokers,
        "subscribe": topic,
        "startingOffsets": "latest",
        "maxOffsetsPerTrigger": "10000"
    }
    
    if not local_mode:
        options.update({
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "AWS_MSK_IAM",
            "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
            "kafka.sasl.client.callback.handler.class": "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        })
    
    df = spark.readStream.format("kafka").options(**options).load()
    
    parsed = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    parsed = parsed.withColumn(
        "event_time",
        (col("ts") / 1000).cast("timestamp")
    )
    
    return parsed


def compute_metrics(orders_df, fills_df, nbbo_df, realized_spread_horizon_s=5):
    """
    Compute execution quality metrics.
    
    Joins:
    1. fills + orders (on order_id)
    2. result + nbbo (temporal join on symbol and timestamp)
    3. result + future_nbbo (for realized spread)
    """
    
    # Add watermarks
    orders_with_wm = orders_df.withWatermark("event_time", "10 seconds")
    fills_with_wm = fills_df.withWatermark("event_time", "10 seconds")
    nbbo_with_wm = nbbo_df.withWatermark("event_time", "5 seconds")
    
    # Join fills with orders
    fills_with_orders = fills_with_wm.join(
        orders_with_wm,
        fills_with_wm.order_id == orders_with_wm.order_id,
        "inner"
    ).select(
        fills_with_wm["*"],
        orders_with_wm.order_id.alias("orig_order_id"),
        orders_with_wm.ts.alias("order_ts"),
        orders_with_wm.event_time.alias("order_event_time")
    )
    
    # Join with NBBO at order time (temporal join)
    # Find NBBO within 1 second before order
    fills_with_nbbo = fills_with_orders.join(
        nbbo_with_wm.alias("nbbo_at_order"),
        expr("""
            fills_with_orders.symbol = nbbo_at_order.symbol AND
            nbbo_at_order.event_time <= fills_with_orders.order_event_time AND
            nbbo_at_order.event_time > fills_with_orders.order_event_time - interval 1 second
        """),
        "left"
    ).select(
        fills_with_orders["*"],
        col("nbbo_at_order.nbb").alias("nbb_at_order"),
        col("nbbo_at_order.nbo").alias("nbo_at_order"),
        col("nbbo_at_order.mid").alias("mid_at_order")
    )
    
    # Compute direction indicator
    metrics = fills_with_nbbo.withColumn(
        "direction",
        when(col("side") == "BUY", lit(1)).otherwise(lit(-1))
    )
    
    # Compute effective spread
    # ES = 2 * d * (p_exec - m(t_order))
    metrics = metrics.withColumn(
        "effective_spread",
        2 * col("direction") * (col("exec_price") - col("mid_at_order"))
    )
    
    # Compute effective spread in basis points
    # ES_bps = 10,000 * ES / m(t_order)
    metrics = metrics.withColumn(
        "effective_spread_bps",
        10000 * col("effective_spread") / col("mid_at_order")
    )
    
    # Compute price improvement
    # BUY: PI = NBO - p_exec
    # SELL: PI = p_exec - NBB
    metrics = metrics.withColumn(
        "price_improvement",
        when(
            col("side") == "BUY",
            col("nbo_at_order") - col("exec_price")
        ).otherwise(
            col("exec_price") - col("nbb_at_order")
        )
    )
    
    # Join with future NBBO for realized spread
    # Find NBBO at t + horizon
    nbbo_future = nbbo_with_wm.alias("nbbo_future")
    
    metrics_with_realized = metrics.join(
        nbbo_future,
        expr(f"""
            metrics.symbol = nbbo_future.symbol AND
            nbbo_future.event_time >= metrics.event_time + interval {realized_spread_horizon_s} seconds AND
            nbbo_future.event_time < metrics.event_time + interval {realized_spread_horizon_s + 1} seconds
        """),
        "left"
    ).select(
        metrics["*"],
        col("nbbo_future.mid").alias("mid_at_future")
    )
    
    # Compute realized spread
    # RS = 2 * d * (p_exec - m(t_order + T))
    metrics_with_realized = metrics_with_realized.withColumn(
        "realized_spread",
        when(
            col("mid_at_future").isNotNull(),
            2 * col("direction") * (col("exec_price") - col("mid_at_future"))
        ).otherwise(lit(None))
    )
    
    metrics_with_realized = metrics_with_realized.withColumn(
        "realized_spread_bps",
        when(
            col("realized_spread").isNotNull(),
            10000 * col("realized_spread") / col("mid_at_order")
        ).otherwise(lit(None))
    )
    
    # Select final columns
    final_metrics = metrics_with_realized.select(
        col("ts"),
        col("order_id"),
        col("fill_id"),
        col("symbol"),
        col("side"),
        col("exec_price"),
        col("exec_qty"),
        col("nbb_at_order"),
        col("nbo_at_order"),
        col("mid_at_order"),
        col("effective_spread"),
        col("effective_spread_bps"),
        col("price_improvement"),
        col("realized_spread"),
        col("realized_spread_bps"),
        col("venue")
    )
    
    return final_metrics


def write_metrics_stream(metrics_df, kafka_brokers, checkpoint_location, local_mode=False):
    """Write metrics to Kafka topic."""
    output = metrics_df.select(
        to_json(struct("*")).alias("value")
    )
    
    options = {
        "kafka.bootstrap.servers": kafka_brokers,
        "topic": "bexec.metrics.v1",
        "checkpointLocation": checkpoint_location
    }
    
    if not local_mode:
        options.update({
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "AWS_MSK_IAM",
            "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
            "kafka.sasl.client.callback.handler.class": "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        })
    
    query = (output
        .writeStream
        .format("kafka")
        .options(**options)
        .outputMode("append")
        .start())
    
    return query


def main():
    parser = argparse.ArgumentParser(description="Metrics Calculator")
    parser.add_argument("--kafka-brokers", required=True, help="Kafka bootstrap brokers")
    parser.add_argument("--checkpoint-location", required=True, help="S3 checkpoint location")
    parser.add_argument("--realized-spread-horizon", type=int, default=5, help="Realized spread horizon (seconds)")
    parser.add_argument("--local", action="store_true", help="Run in local mode")
    args = parser.parse_args()
    
    spark = create_spark_session("Metrics Calculator", args.local)
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Starting Metrics Calculator...")
    print(f"Realized spread horizon: {args.realized_spread_horizon}s")
    
    # Read streams
    orders = read_stream(spark, "orders.v1", ORDER_SCHEMA, args.kafka_brokers, args.local)
    fills = read_stream(spark, "fills.v1", FILL_SCHEMA, args.kafka_brokers, args.local)
    nbbo = read_stream(spark, "nbbo.v1", NBBO_SCHEMA, args.kafka_brokers, args.local)
    
    # Compute metrics
    metrics = compute_metrics(orders, fills, nbbo, args.realized_spread_horizon)
    
    # Write metrics
    query = write_metrics_stream(metrics, args.kafka_brokers, args.checkpoint_location, args.local)
    
    # Console output for debugging
    if args.local:
        console_query = (metrics
            .writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", False)
            .start())
    
    print("Metrics Calculator started successfully")
    query.awaitTermination()


if __name__ == "__main__":
    main()
