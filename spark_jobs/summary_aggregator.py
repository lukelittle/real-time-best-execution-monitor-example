"""
Summary Aggregator - Spark Structured Streaming Job

Aggregates execution quality metrics by venue and symbol over time windows.
Produces periodic summaries and generates alerts when quality degrades.
"""

import sys
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, avg, sum as spark_sum, when, lit,
    to_json, struct, from_json, current_timestamp
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, IntegerType


METRICS_SCHEMA = StructType([
    StructField("ts", LongType(), False),
    StructField("order_id", StringType(), False),
    StructField("fill_id", StringType(), False),
    StructField("symbol", StringType(), False),
    StructField("side", StringType(), False),
    StructField("exec_price", DoubleType(), False),
    StructField("exec_qty", IntegerType(), False),
    StructField("nbb_at_order", DoubleType(), True),
    StructField("nbo_at_order", DoubleType(), True),
    StructField("mid_at_order", DoubleType(), True),
    StructField("effective_spread", DoubleType(), True),
    StructField("effective_spread_bps", DoubleType(), True),
    StructField("price_improvement", DoubleType(), True),
    StructField("realized_spread", DoubleType(), True),
    StructField("realized_spread_bps", DoubleType(), True),
    StructField("venue", StringType(), False)
])


def create_spark_session(app_name, local_mode=False):
    """Create Spark session."""
    builder = SparkSession.builder.appName(app_name)
    
    if local_mode:
        builder = builder.master("local[*]")
    else:
        builder = (builder
            .config("spark.sql.streaming.checkpointLocation", "s3://BUCKET/checkpoints/summaries/")
            .config("spark.sql.adaptive.enabled", "true"))
    
    return builder.getOrCreate()


def read_metrics_stream(spark, kafka_brokers, local_mode=False):
    """Read metrics from Kafka."""
    options = {
        "kafka.bootstrap.servers": kafka_brokers,
        "subscribe": "bexec.metrics.v1",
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
        from_json(col("value").cast("string"), METRICS_SCHEMA).alias("data")
    ).select("data.*")
    
    parsed = parsed.withColumn(
        "event_time",
        (col("ts") / 1000).cast("timestamp")
    )
    
    return parsed


def compute_summaries(metrics_df, window_duration="1 minute"):
    """
    Compute aggregated summaries per venue and symbol.
    
    Metrics:
    - Number of fills
    - Average effective spread (bps)
    - Average price improvement
    - Percentage with price improvement
    - Percentage at or better than NBBO
    - Average realized spread (bps)
    """
    
    # Add watermark
    metrics_with_wm = metrics_df.withWatermark("event_time", "15 seconds")
    
    # Filter out rows with null metrics (failed joins)
    valid_metrics = metrics_with_wm.filter(
        col("effective_spread_bps").isNotNull()
    )
    
    # Aggregate by window, venue, and symbol
    summaries = valid_metrics.groupBy(
        window(col("event_time"), window_duration),
        col("venue"),
        col("symbol")
    ).agg(
        count("*").alias("num_fills"),
        avg("effective_spread_bps").alias("avg_effective_spread_bps"),
        avg("price_improvement").alias("avg_price_improvement"),
        (spark_sum(when(col("price_improvement") > 0, 1).otherwise(0)) / count("*")).alias("pct_price_improved"),
        (spark_sum(when(col("price_improvement") >= 0, 1).otherwise(0)) / count("*")).alias("pct_at_nbbo_or_better"),
        avg("realized_spread_bps").alias("avg_realized_spread_bps")
    )
    
    # Add window timestamps
    summaries = summaries.select(
        col("window.start").cast("long").alias("window_start"),
        col("window.end").cast("long").alias("window_end"),
        col("symbol"),
        col("venue"),
        col("num_fills"),
        col("avg_effective_spread_bps"),
        col("avg_price_improvement"),
        col("pct_price_improved"),
        col("pct_at_nbbo_or_better"),
        col("avg_realized_spread_bps")
    )
    
    return summaries


def generate_alerts(summaries_df, threshold_es_bps=5.0, threshold_pi_rate=0.30):
    """
    Generate alerts when execution quality degrades.
    
    Alert conditions:
    - Average effective spread exceeds threshold
    - Price improvement rate falls below threshold
    """
    
    alerts = summaries_df.filter(
        (col("avg_effective_spread_bps") > threshold_es_bps) |
        (col("pct_price_improved") < threshold_pi_rate)
    )
    
    # Add alert metadata
    alerts = alerts.withColumn(
        "alert_type",
        when(col("avg_effective_spread_bps") > threshold_es_bps, lit("HIGH_EFFECTIVE_SPREAD"))
        .when(col("pct_price_improved") < threshold_pi_rate, lit("LOW_PRICE_IMPROVEMENT"))
        .otherwise(lit("UNKNOWN"))
    )
    
    alerts = alerts.withColumn(
        "threshold_value",
        when(col("alert_type") == "HIGH_EFFECTIVE_SPREAD", lit(threshold_es_bps))
        .otherwise(lit(threshold_pi_rate))
    )
    
    alerts = alerts.withColumn(
        "actual_value",
        when(col("alert_type") == "HIGH_EFFECTIVE_SPREAD", col("avg_effective_spread_bps"))
        .otherwise(col("pct_price_improved"))
    )
    
    alerts = alerts.withColumn(
        "ts",
        (current_timestamp().cast("long") * 1000)
    )
    
    return alerts


def write_summaries_stream(summaries_df, kafka_brokers, checkpoint_location, local_mode=False):
    """Write summaries to Kafka."""
    output = summaries_df.select(
        to_json(struct("*")).alias("value")
    )
    
    options = {
        "kafka.bootstrap.servers": kafka_brokers,
        "topic": "bexec.summaries.v1",
        "checkpointLocation": f"{checkpoint_location}/summaries"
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


def write_alerts_stream(alerts_df, kafka_brokers, checkpoint_location, local_mode=False):
    """Write alerts to Kafka."""
    output = alerts_df.select(
        to_json(struct("*")).alias("value")
    )
    
    options = {
        "kafka.bootstrap.servers": kafka_brokers,
        "topic": "bexec.alerts.v1",
        "checkpointLocation": f"{checkpoint_location}/alerts"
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


def write_to_dynamodb(summaries_df, table_name, checkpoint_location):
    """
    Write summaries to DynamoDB.
    
    Note: This uses foreachBatch to write to DynamoDB.
    """
    
    def write_batch_to_dynamodb(batch_df, batch_id):
        """Write a batch to DynamoDB."""
        import boto3
        from decimal import Decimal
        
        dynamodb = boto3.resource('dynamodb')
        table = dynamodb.Table(table_name)
        
        # Convert to list of dicts
        rows = batch_df.collect()
        
        with table.batch_writer() as batch:
            for row in rows:
                item = {
                    'pk': f"{row.venue}#{row.symbol}",
                    'sk': row.window_start,
                    'window_start': row.window_start,
                    'window_end': row.window_end,
                    'symbol': row.symbol,
                    'venue': row.venue,
                    'num_fills': row.num_fills,
                    'avg_effective_spread_bps': Decimal(str(row.avg_effective_spread_bps)) if row.avg_effective_spread_bps else None,
                    'avg_price_improvement': Decimal(str(row.avg_price_improvement)) if row.avg_price_improvement else None,
                    'pct_price_improved': Decimal(str(row.pct_price_improved)) if row.pct_price_improved else None,
                    'pct_at_nbbo_or_better': Decimal(str(row.pct_at_nbbo_or_better)) if row.pct_at_nbbo_or_better else None,
                    'avg_realized_spread_bps': Decimal(str(row.avg_realized_spread_bps)) if row.avg_realized_spread_bps else None
                }
                batch.put_item(Item=item)
    
    query = (summaries_df
        .writeStream
        .foreachBatch(write_batch_to_dynamodb)
        .option("checkpointLocation", f"{checkpoint_location}/dynamodb")
        .start())
    
    return query


def main():
    parser = argparse.ArgumentParser(description="Summary Aggregator")
    parser.add_argument("--kafka-brokers", required=True, help="Kafka bootstrap brokers")
    parser.add_argument("--checkpoint-location", required=True, help="S3 checkpoint location")
    parser.add_argument("--dynamodb-table", help="DynamoDB table name")
    parser.add_argument("--window-duration", default="1 minute", help="Aggregation window duration")
    parser.add_argument("--threshold-es-bps", type=float, default=5.0, help="Alert threshold for effective spread")
    parser.add_argument("--threshold-pi-rate", type=float, default=0.30, help="Alert threshold for price improvement rate")
    parser.add_argument("--local", action="store_true", help="Run in local mode")
    args = parser.parse_args()
    
    spark = create_spark_session("Summary Aggregator", args.local)
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Starting Summary Aggregator...")
    print(f"Window duration: {args.window_duration}")
    print(f"Alert thresholds: ES={args.threshold_es_bps} bps, PI rate={args.threshold_pi_rate}")
    
    # Read metrics
    metrics = read_metrics_stream(spark, args.kafka_brokers, args.local)
    
    # Compute summaries
    summaries = compute_summaries(metrics, args.window_duration)
    
    # Generate alerts
    alerts = generate_alerts(summaries, args.threshold_es_bps, args.threshold_pi_rate)
    
    # Write summaries to Kafka
    summaries_query = write_summaries_stream(summaries, args.kafka_brokers, args.checkpoint_location, args.local)
    
    # Write alerts to Kafka
    alerts_query = write_alerts_stream(alerts, args.kafka_brokers, args.checkpoint_location, args.local)
    
    # Write to DynamoDB (AWS only)
    if args.dynamodb_table and not args.local:
        dynamodb_query = write_to_dynamodb(summaries, args.dynamodb_table, args.checkpoint_location)
    
    # Console output for debugging
    if args.local:
        console_query = (summaries
            .writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", False)
            .start())
        
        alerts_console = (alerts
            .writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", False)
            .start())
    
    print("Summary Aggregator started successfully")
    summaries_query.awaitTermination()


if __name__ == "__main__":
    main()
