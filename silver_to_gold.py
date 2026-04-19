#!/usr/bin/env python3
"""
Silver → Gold PySpark Transformation (AWS Glue ETL)
=====================================================
Runs on AWS Glue (auto-scaling DPUs) every 15-30 minutes.
Joins all three sources into a star schema:

  1. fact_orders     — orders + payments + fraud flags joined
  2. fact_payments   — payment-level detail with order context
  3. dim_users       — SCD Type 2 user dimension
  4. agg_daily       — pre-aggregated daily summary for dashboard

Usage:
  # Local testing
  spark-submit silver_to_gold.py \
    --silver-path ./silver_output \
    --gold-path ./gold_output \
    --bronze-path ./generated_data

  # AWS Glue (arguments passed via job parameters)
  # --silver-path  s3://your-bucket/silver
  # --gold-path    s3://your-bucket/gold
  # --bronze-path  s3://your-bucket/bronze

For AWS Glue deployment:
  - Upload this script to S3
  - Create Glue Job pointing to it
  - Set --silver-path and --gold-path as job parameters
  - Glue wraps this in GlueContext automatically
"""

import argparse
import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, BooleanType
from pyspark.sql.window import Window


def create_spark_session():
    """Create SparkSession. On Glue, this is provided by GlueContext."""
    return (
        SparkSession.builder
        .appName("SilverToGold")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


# ══════════════════════════════════════════════════════════════════════════════
# 1. FACT_ORDERS — The core fact table
# ══════════════════════════════════════════════════════════════════════════════
def build_fact_orders(spark, silver_path, gold_path):
    """
    Join silver_orders + silver_payments + silver_fraud_flags
    into a single denormalised fact table.

    Columns:
      order_id, user_id, order_date, status, order_amount,
      payment_count, payment_total, has_split_payment,
      is_fraud_flagged, fraud_type, fraud_risk_score,
      created_at, _processed_at
    """
    print("\n" + "=" * 60)
    print("📦 Building FACT_ORDERS")
    print("=" * 60)

    # ── Read Silver tables ──
    orders = spark.read.parquet(os.path.join(silver_path, "silver_orders"))
    payments = spark.read.parquet(os.path.join(silver_path, "silver_payments"))
    fraud = spark.read.parquet(os.path.join(silver_path, "silver_fraud_flags"))

    print(f"  Silver orders:  {orders.count():,}")
    print(f"  Silver payments: {payments.count():,}")
    print(f"  Silver fraud:    {fraud.count():,}")

    # ── Aggregate payments per order ──
    payments_agg = (
        payments
        .groupBy("order_id")
        .agg(
            F.count("charge_id").alias("payment_count"),
            F.sum("amount_dollars").alias("payment_total"),
            F.collect_set("payment_method").alias("payment_methods"),
            F.max("risk_score").alias("payment_risk_score"),
            F.min("payment_timestamp").alias("first_payment_at"),
        )
        .withColumn("has_split_payment", F.col("payment_count") > 1)
        .withColumn("payment_methods_str",
                     F.array_join(F.col("payment_methods"), ", "))
        .drop("payment_methods")
    )

    # ── Aggregate fraud flags per order (take highest risk) ──
    fraud_agg = (
        fraud
        .groupBy("order_id")
        .agg(
            F.lit(True).alias("is_fraud_flagged"),
            F.max("risk_score").alias("fraud_risk_score"),
            F.first("flag_type").alias("fraud_type"),
            F.first("reason").alias("fraud_reason"),
            F.count("flag_id").alias("fraud_flag_count"),
        )
    )

    # ── Join: orders LEFT JOIN payments LEFT JOIN fraud ──
    fact_orders = (
        orders
        .join(payments_agg, "order_id", "left")
        .join(fraud_agg, "order_id", "left")
        .select(
            # Order dimensions
            F.col("order_id"),
            F.col("user_id"),
            F.col("order_date"),
            F.col("status"),
            F.col("total_amount").alias("order_amount"),
            F.col("city").alias("shipping_city"),
            F.col("state").alias("shipping_state"),
            # Payment metrics
            F.coalesce(F.col("payment_count"), F.lit(0)).alias("payment_count"),
            F.coalesce(F.col("payment_total"), F.lit(0.0)).alias("payment_total"),
            F.coalesce(F.col("has_split_payment"), F.lit(False)).alias("has_split_payment"),
            F.col("payment_methods_str").alias("payment_methods"),
            F.col("payment_risk_score"),
            F.col("first_payment_at"),
            # Fraud metrics
            F.coalesce(F.col("is_fraud_flagged"), F.lit(False)).alias("is_fraud_flagged"),
            F.col("fraud_risk_score"),
            F.col("fraud_type"),
            F.col("fraud_reason"),
            F.coalesce(F.col("fraud_flag_count"), F.lit(0)).alias("fraud_flag_count"),
            # Computed
            F.round(
                F.col("total_amount") - F.coalesce(F.col("payment_total"), F.lit(0.0)), 2
            ).alias("payment_gap"),
            # Metadata
            F.col("created_at"),
            F.current_timestamp().alias("_processed_at"),
        )
    )

    # ── Write Gold ──
    output_path = os.path.join(gold_path, "fact_orders")
    fact_orders.write.mode("overwrite").partitionBy("order_date").parquet(output_path)

    total = fact_orders.count()
    fraud_count = fact_orders.filter(F.col("is_fraud_flagged")).count()
    split_count = fact_orders.filter(F.col("has_split_payment")).count()

    print(f"  ✅ fact_orders written: {total:,}")
    print(f"     Fraud-flagged orders: {fraud_count:,} ({fraud_count/max(total,1)*100:.1f}%)")
    print(f"     Split-payment orders: {split_count:,} ({split_count/max(total,1)*100:.1f}%)")

    return fact_orders


# ══════════════════════════════════════════════════════════════════════════════
# 2. FACT_PAYMENTS — Payment-level detail
# ══════════════════════════════════════════════════════════════════════════════
def build_fact_payments(spark, silver_path, gold_path):
    """
    Silver payments with order context joined in.
    One row per payment (not per order).
    """
    print("\n" + "=" * 60)
    print("💳 Building FACT_PAYMENTS")
    print("=" * 60)

    payments = spark.read.parquet(os.path.join(silver_path, "silver_payments"))
    orders = spark.read.parquet(os.path.join(silver_path, "silver_orders"))

    # Join payment with order context
    fact_payments = (
        payments
        .join(
            orders.select(
                F.col("order_id"),
                F.col("order_date"),
                F.col("status").alias("order_status"),
                F.col("user_id").alias("order_user_id")
            ),
            "order_id",
            "left"
        )
        .select(
            F.col("charge_id").alias("payment_id"),
            F.col("payment_intent"),
            F.col("order_id"),
            payments["user_id"],
            F.col("amount_dollars").alias("amount"),
            F.col("currency"),
            F.col("payment_method"),
            F.col("status").alias("payment_status"),
            F.col("payment_source"),
            F.col("card_brand"),
            F.col("card_last4"),
            F.col("risk_score"),
            F.col("payment_timestamp"),
            F.col("order_date"),
            F.col("receipt_email_hash"),
            F.current_timestamp().alias("_processed_at"),
        )
        .withColumn("payment_date", F.to_date(F.col("payment_timestamp")))
    )

    # ── Write Gold ──
    output_path = os.path.join(gold_path, "fact_payments")
    fact_payments.write.mode("overwrite").partitionBy("payment_date").parquet(output_path)

    total = fact_payments.count()
    print(f"  ✅ fact_payments written: {total:,}")

    # Payment method breakdown
    print("     Payment method breakdown:")
    method_counts = (
        fact_payments.groupBy("payment_method")
        .agg(
            F.count("*").alias("count"),
            F.round(F.sum("amount"), 2).alias("total_amount")
        )
        .orderBy(F.col("count").desc())
        .collect()
    )
    for row in method_counts:
        print(f"       {row['payment_method']:15s}: {row['count']:>8,} txns  "
              f"${row['total_amount']:>12,.2f}")

    return fact_payments


# ══════════════════════════════════════════════════════════════════════════════
# 3. DIM_USERS — SCD Type 2
# ══════════════════════════════════════════════════════════════════════════════
def build_dim_users(spark, silver_path, gold_path, bronze_path):
    """
    Build SCD Type 2 user dimension from silver_users + address history.

    Each user can have multiple rows — one per address period.
    Surrogate key (user_key) for joining with fact tables.
    """
    print("\n" + "=" * 60)
    print("👤 Building DIM_USERS (SCD Type 2)")
    print("=" * 60)

    users = spark.read.parquet(os.path.join(silver_path, "silver_users"))

    # Read address history from Bronze (it has the raw SCD data)
    history_path = os.path.join(bronze_path, "postgresql", "user_address_history.csv")
    try:
        # Try reading the file — works on both local and S3
        history = (
            spark.read.option("header", True).option("inferSchema", True)
            .csv(history_path)
        )
        has_history = history.head(1) is not None and len(history.head(1)) > 0
    except Exception:
        has_history = False

    if has_history:
        history_count = history.count()
        print(f"  Address history records: {history_count:,}")

        # Users WITH address changes — create multiple rows
        users_with_history = history.select("user_id").distinct()

        # Current users without history — single row
        users_no_history = (
            users
            .join(users_with_history, "user_id", "left_anti")
            .select(
                F.col("user_id"),
                F.col("city"),
                F.col("state"),
                F.col("postcode"),
                F.col("country"),
                F.col("date_of_birth"),
                F.col("email_hash"),
                F.col("phone_hash"),
                F.col("name_hash"),
                F.col("email_valid"),
                F.col("created_at").alias("valid_from"),
                F.lit("9999-12-31T23:59:59").alias("valid_to"),
                F.lit(True).alias("is_current"),
            )
        )

        # Users with history — join history with user attributes
        users_with_changes = (
            history
            .join(
                users.select(
                    "user_id", "date_of_birth", "email_hash",
                    "phone_hash", "name_hash", "email_valid", "country"
                ),
                "user_id",
                "inner"
            )
            .select(
                F.col("user_id"),
                history["city"],
                history["state"],
                history["postcode"],
                F.col("country"),
                F.col("date_of_birth"),
                F.col("email_hash"),
                F.col("phone_hash"),
                F.col("name_hash"),
                F.col("email_valid"),
                F.col("valid_from"),
                F.col("valid_to"),
                F.col("is_current").cast(BooleanType()),
            )
        )

        # Union both sets
        dim_users = users_no_history.unionByName(users_with_changes)
    else:
        print("  No address history found — single row per user")
        dim_users = (
            users
            .select(
                F.col("user_id"),
                F.col("city"),
                F.col("state"),
                F.col("postcode"),
                F.col("country"),
                F.col("date_of_birth"),
                F.col("email_hash"),
                F.col("phone_hash"),
                F.col("name_hash"),
                F.col("email_valid"),
                F.col("created_at").alias("valid_from"),
                F.lit("9999-12-31T23:59:59").alias("valid_to"),
                F.lit(True).alias("is_current"),
            )
        )

    # ── Generate surrogate key ──
    dim_users = (
        dim_users
        .withColumn("user_key",
                     F.sha2(F.concat_ws("|",
                                        F.col("user_id"),
                                        F.col("valid_from")), 256))
        .withColumn("_processed_at", F.current_timestamp())
    )

    # ── Write Gold ──
    output_path = os.path.join(gold_path, "dim_users")
    dim_users.write.mode("overwrite").parquet(output_path)

    total = dim_users.count()
    current = dim_users.filter(F.col("is_current")).count()
    historical = total - current

    print(f"  ✅ dim_users written: {total:,}")
    print(f"     Current records:    {current:,}")
    print(f"     Historical records: {historical:,}")

    return dim_users


# ══════════════════════════════════════════════════════════════════════════════
# 4. AGG_DAILY — Pre-aggregated dashboard summary
# ══════════════════════════════════════════════════════════════════════════════
def build_agg_daily(spark, gold_path):
    """
    Pre-aggregate fact_orders by date for fast dashboard rendering.
    QuickSight reads this table for the top-level KPIs.
    """
    print("\n" + "=" * 60)
    print("📊 Building AGG_DAILY_SUMMARY")
    print("=" * 60)

    fact_orders = spark.read.parquet(os.path.join(gold_path, "fact_orders"))

    agg_daily = (
        fact_orders
        .groupBy("order_date")
        .agg(
            # Volume
            F.count("order_id").alias("total_orders"),
            F.countDistinct("user_id").alias("unique_customers"),
            # Revenue
            F.round(F.sum("order_amount"), 2).alias("total_revenue"),
            F.round(F.avg("order_amount"), 2).alias("avg_order_value"),
            F.round(F.max("order_amount"), 2).alias("max_order_value"),
            F.round(F.min("order_amount"), 2).alias("min_order_value"),
            # Payments
            F.round(F.sum("payment_total"), 2).alias("total_payments_collected"),
            F.sum(F.when(F.col("has_split_payment"), 1).otherwise(0))
             .alias("split_payment_orders"),
            # Fraud
            F.sum(F.when(F.col("is_fraud_flagged"), 1).otherwise(0))
             .alias("fraud_flagged_orders"),
            F.round(
                F.sum(F.when(F.col("is_fraud_flagged"), F.col("order_amount"))
                       .otherwise(0)), 2
            ).alias("fraud_flagged_amount"),
            F.round(F.avg(
                F.when(F.col("is_fraud_flagged"), F.col("fraud_risk_score"))
            ), 1).alias("avg_fraud_risk_score"),
            # Status breakdown
            F.sum(F.when(F.col("status") == "delivered", 1).otherwise(0))
             .alias("delivered_count"),
            F.sum(F.when(F.col("status") == "refunded", 1).otherwise(0))
             .alias("refunded_count"),
            F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0))
             .alias("cancelled_count"),
            F.sum(F.when(F.col("status") == "pending", 1).otherwise(0))
             .alias("pending_count"),
        )
        .withColumn("fraud_rate_pct",
                     F.round(F.col("fraud_flagged_orders") /
                             F.col("total_orders") * 100, 2))
        .withColumn("refund_rate_pct",
                     F.round(F.col("refunded_count") /
                             F.col("total_orders") * 100, 2))
        .withColumn("payment_gap",
                     F.round(F.col("total_revenue") -
                             F.col("total_payments_collected"), 2))
        .withColumn("_processed_at", F.current_timestamp())
        .orderBy("order_date")
    )

    # ── Write Gold ──
    output_path = os.path.join(gold_path, "agg_daily_summary")
    agg_daily.write.mode("overwrite").parquet(output_path)

    total_days = agg_daily.count()
    totals = agg_daily.agg(
        F.sum("total_orders").alias("orders"),
        F.sum("total_revenue").alias("revenue"),
        F.sum("fraud_flagged_orders").alias("fraud"),
    ).collect()[0]

    print(f"  ✅ agg_daily_summary written: {total_days:,} days")
    print(f"     Total orders:   {totals['orders']:,.0f}")
    print(f"     Total revenue:  ${totals['revenue']:,.2f}")
    print(f"     Fraud flagged:  {totals['fraud']:,.0f}")

    # Show sample
    print("\n  Sample (last 5 days):")
    agg_daily.orderBy(F.col("order_date").desc()).select(
        "order_date", "total_orders", "total_revenue",
        "fraud_flagged_orders", "fraud_rate_pct"
    ).show(5, truncate=False)

    return agg_daily


# ══════════════════════════════════════════════════════════════════════════════
# SUMMARY
# ══════════════════════════════════════════════════════════════════════════════
def print_summary(gold_path):
    print("\n" + "═" * 60)
    print("📊 SILVER → GOLD COMPLETE")
    print("═" * 60)
    print(f"  Output: {gold_path}")
    print(f"  Timestamp: {datetime.now().isoformat()}")
    print()
    print("  Gold tables created:")
    print("    ✓ fact_orders         — orders + payments + fraud joined")
    print("    ✓ fact_payments       — payment-level detail")
    print("    ✓ dim_users           — SCD Type 2 with surrogate keys")
    print("    ✓ agg_daily_summary   — pre-aggregated for dashboard")
    print()
    print("  Star schema relationships:")
    print("    fact_orders.user_id    → dim_users.user_id")
    print("    fact_payments.order_id → fact_orders.order_id")
    print("    agg_daily.order_date   → fact_orders.order_date")
    print()
    print("  Ready for: Athena queries / Redshift Serverless / QuickSight")


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
def main():
    parser = argparse.ArgumentParser(description="Silver → Gold PySpark ETL (Glue)")
    parser.add_argument("--silver-path", required=True, help="Path to Silver data")
    parser.add_argument("--gold-path", required=True, help="Path to write Gold data")
    parser.add_argument("--bronze-path", required=True,
                        help="Path to Bronze (for address history)")
    args, _ = parser.parse_known_args()

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("═" * 60)
    print("🔄 SILVER → GOLD TRANSFORMATION (Glue ETL)")
    print(f"   Silver:  {args.silver_path}")
    print(f"   Gold:    {args.gold_path}")
    print(f"   Bronze:  {args.bronze_path}")
    print(f"   Started: {datetime.now().isoformat()}")
    print("═" * 60)

    try:
        build_fact_orders(spark, args.silver_path, args.gold_path)
        build_fact_payments(spark, args.silver_path, args.gold_path)
        build_dim_users(spark, args.silver_path, args.gold_path, args.bronze_path)
        build_agg_daily(spark, args.gold_path)
        print_summary(args.gold_path)
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
