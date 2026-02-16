"""
NBBO Calculator - Spark Structured Streaming Job

Consumes quotes from multiple venues and computes the National Best Bid and Offer (NBBO).
"""

import sys
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, max as spark_max, min as spark_min, window, current_timestamp,
    to_json, struct, from_json, expr
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType, IntegerType


# Schema for quotes.v1
QUOTE_SCHEMA = StructType([
    StructField("venue", StringType(), False),
    StructField("symbol", StringType(), False),
    StructField("bid", DoubleType(), False),
    StructField("ask", DoubleType(), False),
    StructField("bid_size", IntegerType(), False),
    StructField("ask_size", IntegerType(), False),
    StructField("ts", LongType(), False)
])


def create_spark_session(app_name, local_mode=False):
    """Create Spark session with appropriate configuration."""
    builder = SparkSession.builder.appName(app_name)
    
    if local_mode:
        builder = builder.master("local[*]")
    else:
        # EMR Serverless configuration
        builder = (builder
            .config("spark.sql.streaming.checkpointLocation", "s3://BUCKET/checkpoints/nbbo/")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true"))
    
    return builder.getOrCreate()


def read_quotes_stream(spark, kafka_brokers, local_mode=False):
    """Read quotes from Kafka topic."""
    options = {
        "kafka.bootstrap.servers": kafka_brokers,
        "subscribe": "quotes.v1",
        "startingOffsets": "latest",
        "maxOffsetsPerTrigger": "10000"
    }
    
    if not local_mode:
        # MSK IAM authentication
        options.update({
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "AWS_MSK_IAM",
            "kafka.sasl.jaas.config": "software.amazon.msk.auth.iam.IAMLoginModule required;",
            "kafka.sasl.client.callback.handler.class": "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        })
    
    df = spark.readStream.format("kafka").options(**options).load()
    
    # Parse JSON value
    quotes = df.select(
        from_json(col("value").cast("string"), QUOTE_SCHEMA).alias("data")
    ).select("data.*")
    
    # Convert timestamp to Spark timestamp type
    quotes = quotes.withColumn(
        "event_time",
        (col("ts") / 1000).cast("timestamp")
    )
    
    return quotes


def compute_nbbo(quotes_df):
    """
    Compute NBBO from quotes across all venues.
    
    NBBO = National Best Bid and Offer
    - NBB (National Best Bid): Highest bid across all venues
    - NBO (National Best Offer): Lowest ask across all venues
    """
    # Add watermark for late data handling (5 seconds)
    quotes_with_watermark = quotes_df.withWatermark("event_time", "5 seconds")
    
    # Group by symbol and time window (100ms tumbling windows)
    nbbo = (quotes_with_watermark
        .groupBy(
            col("symbol"),
            window(col("event_time"), "100 milliseconds")
        )
        .agg(
            spark_max("bid").alias("nbb"),  # National Best Bid
            spark_min("ask").alias("nbo")   # National Best Offer
        )
        .select(
            col("symbol"),
            col("nbb"),
            col("nbo"),
            ((col("nbb") + col("nbo")) / 2).alias("mid"),
            col("window.end").alias("event_time"),
            (col("window.end").cast("long") * 1000).alias("ts")
        ))
    
    # Flag locked/crossed markets (anomaly detection)
    nbbo = nbbo.withColumn(
        "is_locked_or_crossed",
        col("nbb") >= col("nbo")
    )
    
    return nbbo


def write_nbbo_stream(nbbo_df, kafka_brokers, checkpoint_location, local_mode=False):
    """Write NBBO to Kafka topic."""
    # Convert to JSON
    output = nbbo_df.select(
        to_json(struct(
            col("symbol"),
            col("nbb"),
            col("nbo"),
            col("mid"),
            col("ts"),
            col("is_locked_or_crossed")
        )).alias("value")
    )
    
    options = {
        "kafka.bootstrap.servers": kafka_brokers,
        "topic": "nbbo.v1",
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
    parser = argparse.ArgumentParser(description="NBBO Calculator")
    parser.add_argument("--kafka-brokers", required=True, help="Kafka bootstrap brokers")
    parser.add_argument("--checkpoint-location", required=True, help="S3 checkpoint location")
    parser.add_argument("--local", action="store_true", help="Run in local mode")
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session("NBBO Calculator", args.local)
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Starting NBBO Calculator...")
    print(f"Kafka brokers: {args.kafka_brokers}")
    print(f"Checkpoint location: {args.checkpoint_location}")
    
    # Read quotes stream
    quotes = read_quotes_stream(spark, args.kafka_brokers, args.local)
    
    # Compute NBBO
    nbbo = compute_nbbo(quotes)
    
    # Write NBBO stream
    query = write_nbbo_stream(nbbo, args.kafka_brokers, args.checkpoint_location, args.local)
    
    # Also write to console for debugging (optional)
    if args.local:
        console_query = (nbbo
            .writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", False)
            .start())
    
    print("NBBO Calculator started successfully")
    query.awaitTermination()


if __name__ == "__main__":
    main()
