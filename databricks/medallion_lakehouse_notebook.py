# Databricks notebook source
# MAGIC %md
# MAGIC # Retail Demand & Anomaly Medallion Lakehouse (Databricks Delta Live Tables)
# MAGIC Reads Kafka `retail.pos.events` into Unity Catalog Bronze -> Silver -> Gold Delta tables and syncs Gold KPIs to Snowflake / PostgreSQL.

# COMMAND ----------
import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

EVENT_SCHEMA = StructType(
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


@dlt.table(name="bronze_pos_events", comment="Raw Kafka POS events")
def bronze_pos_events():
    return (
        spark.readStream.format("kafka")  # noqa: F821
        .option("kafka.bootstrap.servers", spark.conf.get("lakehouse.kafka.bootstrap"))  # noqa: F821
        .option("subscribe", "retail.pos.events")
        .load()
        .selectExpr("CAST(value AS STRING) AS raw_json", "timestamp AS ingested_at")
    )


@dlt.table(name="silver_scored_demand", comment="Cleaned events with residual anomaly flags and RCA drivers")
@dlt.expect_or_drop("valid_sku", "sku_id IS NOT NULL AND units_sold >= 0")
def silver_scored_demand():
    return (
        dlt.read_stream("bronze_pos_events")
        .select(F.from_json("raw_json", EVENT_SCHEMA).alias("e"), "ingested_at")
        .select("e.*", "ingested_at")
        .withColumn("residual_pct", F.round(100.0 * (F.col("units_sold") - F.col("expected_units")) / F.greatest(F.lit(1.0), F.col("expected_units")), 2))
        .withColumn("is_anomaly", F.abs(F.col("residual_pct")) >= 35.0)
        .withColumn(
            "root_cause",
            F.when(~F.col("is_anomaly"), F.lit("NORMAL"))
            .when(F.col("supplier_lead_days") >= 8.0, F.lit("SUPPLY_DELAY"))
            .when(F.col("in_stock_rate") < 0.65, F.lit("STOCKOUT_SPIKE"))
            .when((F.col("unit_price") / F.col("baseline_price")) >= 1.20, F.lit("PRICE_SHOCK"))
            .otherwise(F.lit("PROMO_SURGE")),
        )
    )


@dlt.table(name="gold_division_kpis", comment="Division-level WAPE, anomaly counts, and revenue impact")
def gold_division_kpis():
    return dlt.read("silver_scored_demand").groupBy("division").agg(
        F.count("*").alias("total_events"),
        F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
        F.round(100.0 * F.sum(F.abs(F.col("units_sold") - F.col("expected_units"))) / F.greatest(F.lit(1.0), F.sum("expected_units")), 2).alias("wape_pct"),
        F.round(F.sum((F.col("units_sold") - F.col("expected_units")) * F.col("unit_price")), 2).alias("net_revenue_impact_usd"),
    )
