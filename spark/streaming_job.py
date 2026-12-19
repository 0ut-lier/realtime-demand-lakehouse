"""Apache Spark Structured Streaming Medallion job: Kafka -> Bronze -> Silver -> Gold Delta/Snowflake."""

from __future__ import annotations

import os


def run_spark_streaming() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "retail.pos.events")
    checkpoint_root = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/lakehouse-checkpoints")
    output_root = os.getenv("LAKEHOUSE_PARQUET_ROOT", "/tmp/lakehouse-delta")

    spark = (
        SparkSession.builder.appName("RealtimeDemandLakehouse")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    schema = StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("event_ts", StringType(), False),
            StructField("sku_id", StringType(), False),
            StructField("division", StringType(), False),
            StructField("store_id", StringType(), False),
            StructField("units_sold", DoubleType(), False),
            StructField("expected_units", DoubleType(), False),
            StructField("unit_price", DoubleType(), False),
            StructField("baseline_price", DoubleType(), False),
            StructField("promo_discount_pct", DoubleType(), False),
            StructField("in_stock_rate", DoubleType(), False),
            StructField("supplier_lead_days", DoubleType(), False),
        ]
    )

    bronze = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
        .selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS raw_json", "timestamp AS ingested_at")
    )

    silver = (
        bronze.select(F.from_json(F.col("raw_json"), schema).alias("e"), "ingested_at")
        .select("e.*", "ingested_at")
        .withColumn("event_time", F.to_timestamp("event_ts"))
        .withColumn("residual_pct", F.round(100.0 * (F.col("units_sold") - F.col("expected_units")) / F.greatest(F.lit(1.0), F.col("expected_units")), 2))
        .withColumn("is_anomaly", F.abs(F.col("residual_pct")) >= F.lit(35.0))
        .withColumn(
            "root_cause",
            F.when(~F.col("is_anomaly"), F.lit("NORMAL"))
            .when(F.col("supplier_lead_days") >= 8.0, F.lit("SUPPLY_DELAY"))
            .when(F.col("in_stock_rate") < 0.65, F.lit("STOCKOUT_SPIKE"))
            .when((F.col("unit_price") / F.col("baseline_price")) >= 1.20, F.lit("PRICE_SHOCK"))
            .otherwise(F.lit("PROMO_SURGE")),
        )
        .withColumn("revenue_impact_usd", F.round((F.col("units_sold") - F.col("expected_units")) * F.col("unit_price"), 2))
    )

    gold = (
        silver.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "15 minutes"), F.col("division"))
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
            F.round(100.0 * F.sum(F.abs(F.col("units_sold") - F.col("expected_units"))) / F.greatest(F.lit(1.0), F.sum("expected_units")), 2).alias("wape_pct"),
            F.round(F.sum("revenue_impact_usd"), 2).alias("net_revenue_impact_usd"),
        )
    )

    q_silver = (
        silver.writeStream.format("parquet")
        .option("path", f"{output_root}/silver_scored_demand")
        .option("checkpointLocation", f"{checkpoint_root}/silver")
        .outputMode("append")
        .start()
    )
    q_gold = (
        gold.writeStream.format("console")
        .option("truncate", "false")
        .outputMode("update")
        .start()
    )
    q_silver.awaitTermination()
    q_gold.awaitTermination()


if __name__ == "__main__":
    run_spark_streaming()
