#!/usr/bin/env python3
"""
Bronze → Silver PySpark Transformation
========================================
Runs on EC2 (t3.xlarge) every 5 minutes via cron.
Processes each source independently:

  1. Orders  — deduplicate, reject null user_ids, validate schema
  2. Users   — mask PII (SHA-256 on email, phone, name)
  3. Payments — flatten Stripe JSON, convert cents→dollars, validate
  4. Fraud    — validate CSV schema, reject corrupt files, MD5 dedup
  5. Order Items — validate and pass through

Usage:
  # Local testing with generated data
  spark-submit bronze_to_silver.py \
    --bronze-path ./generated_data \
    --silver-path ./silver_output

  # AWS with S3 paths
  spark-submit bronze_to_silver.py \
    --bronze-path s3://your-bucket/bronze \
    --silver-path s3://your-bucket/silver
"""

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, BooleanType, TimestampType, LongType, DateType, MapType
)

# ── Schema Contracts ─────────────────────────────────────────────────────────
TYPE_MAP = {
    "string":    StringType(),
    "integer":   IntegerType(),
    "long":      LongType(),
    "double":    DoubleType(),
    "boolean":   BooleanType(),
    "timestamp": StringType(),  # read as string, cast later (CSVs store as text)
    "date":      StringType(),
    "struct":    MapType(StringType(), StringType()),
}


def load_schema(name, schemas_dir=None):
    """Load schema contract JSON, return (contract_dict, spark_struct_type)."""
    if schemas_dir is None:
        schemas_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schemas")
    if name.startswith("s3"):
        # When running on EC2/Glue, schemas are alongside the script in S3
        schemas_dir = name
    path = os.path.join(schemas_dir, f"{name}_v1.json")

    with open(path) as f:
        contract = json.load(f)

    fields = [StructField(f["name"], TYPE_MAP[f["type"]], f["nullable"]) for f in contract["fields"]]
    return contract, StructType(fields)


def detect_drift(actual_cols, expected_schema, source_name):
    """Log any schema drift between actual file columns and expected schema."""
    expected_names = [f.name for f in expected_schema.fields]
    missing = [c for c in expected_names if c not in actual_cols]
    extra = [c for c in actual_cols if c not in expected_names]

    if missing or extra:
        print(f"  ⚠️ SCHEMA DRIFT detected for {source_name}:")
        if missing:
            print(f"      Missing columns: {missing}")
        if extra:
            print(f"      Unexpected columns: {extra}")
        return False
    print(f"  ✅ Schema contract v1 matches — no drift")
    return True


PIPELINE_VERSION = "bronze-to-silver@v1.2.0"


def generate_run_id():
    """Generate a unique run ID for this pipeline execution."""
    import uuid
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    suffix = uuid.uuid4().hex[:6]
    return f"{ts}_{suffix}"


def write_run_metadata(spark, silver_path, run_id, source_files, row_counts):
    """Append a row to silver/_metadata/pipeline_runs recording this run."""
    metadata_path = os.path.join(silver_path, "_metadata", "pipeline_runs")
    rows = []
    for source, info in row_counts.items():
        rows.append({
            "_run_id": run_id,
            "_pipeline_version": PIPELINE_VERSION,
            "_source_file": source_files.get(source, ""),
            "_source_name": source,
            "_bronze_rows": int(info.get("bronze", 0)),
            "_silver_rows": int(info.get("silver", 0)),
            "_quarantined_rows": int(info.get("quarantined", 0)),
            "_processed_at": datetime.now(timezone.utc).isoformat(),
        })
    if rows:
        df = spark.createDataFrame(rows)
        df.write.mode("append").parquet(metadata_path)
        print(f"  ↳ Run metadata written: {run_id}")


def get_watermark(spark, silver_table_path, timestamp_col="updated_at"):
    """Read max(timestamp_col) from existing Silver table. Returns None if table doesn't exist."""
    try:
        df = spark.read.parquet(silver_table_path)
        max_val = df.agg(F.max(F.col(timestamp_col)).alias("wm")).collect()[0]["wm"]
        if max_val is not None:
            print(f"  📍 Watermark loaded: {timestamp_col} > {max_val}")
            return max_val
    except Exception:
        print(f"  📍 No existing Silver table — processing all rows (initial load)")
    return None


def quarantine_df(df, silver_path, reason):
    """Write a DataFrame to quarantine with a reason label."""
    path = os.path.join(silver_path, "quarantine", reason)
    df_with_reason = df.withColumn("_rejection_reason", F.lit(reason))
    df_with_reason.write.mode("append").parquet(path)


def create_spark_session():
    """Create SparkSession configured for local or EMR/Glue."""
    builder = (
        SparkSession.builder
        .appName("BronzeToSilver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.InstanceProfileCredentialsProvider,com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
    )
    return builder.getOrCreate()


# ══════════════════════════════════════════════════════════════════════════════
# 1. ORDERS — Deduplicate + Validate
# ══════════════════════════════════════════════════════════════════════════════
def process_orders(spark, bronze_path, silver_path, run_id, incremental=True):
    """
    Bronze orders.csv → Silver silver_orders (Parquet)

    Operations:
      - Schema contract validation + drift detection
      - Watermark-based incremental load (process only rows updated since last run)
      - NULL key quarantine
      - Dedup on order_id (keep latest by updated_at)
      - Amount validation
      - Late-arrival detection (order_date older than watermark → re-process partition)
      - Stamp every row with run_id + processing metadata
      - Partition overwrite mode (safe for late-arriving data)
    """
    print("\n" + "=" * 60)
    print("📦 Processing ORDERS: Bronze → Silver")
    print("=" * 60)

    orders_path = os.path.join(bronze_path, "postgresql", "orders.csv")

    # ── Schema Contract Validation ──
    try:
        contract, expected_schema = load_schema("orders")
        print(f"  Schema contract loaded: {contract['name']} v{contract['version']}")

        # First read header only to detect drift
        header_df = spark.read.option("header", True).csv(orders_path).limit(0)
        drift_ok = detect_drift(header_df.columns, expected_schema, "orders")

        if drift_ok:
            # Strict schema enforcement
            df = spark.read.schema(expected_schema).option("header", True).csv(orders_path)
        else:
            # Fall back to permissive — record to quarantine for review
            print(f"  ⚠️ Falling back to permissive read — schema mismatch logged")
            df = spark.read.option("header", True).option("inferSchema", True).csv(orders_path)
    except Exception as e:
        print(f"  ⚠️ Schema loading failed ({e}) — using inferSchema")
        df = spark.read.option("header", True).option("inferSchema", True).csv(orders_path)

    total_bronze = df.count()
    print(f"  Bronze rows read: {total_bronze:,}")

    # ── Cast timestamps early (needed for watermark + late-arrival logic) ──
    df = (df
        .withColumn("updated_at", F.to_timestamp(F.col("updated_at")))
        .withColumn("created_at", F.to_timestamp(F.col("created_at")))
        .withColumn("order_date", F.to_date(F.col("order_date")))
    )

    # ── INCREMENTAL LOAD: apply watermark on updated_at ──
    silver_orders_path = os.path.join(silver_path, "silver_orders")
    if incremental:
        watermark = get_watermark(spark, silver_orders_path, "updated_at")
        if watermark is not None:
            df = df.filter(F.col("updated_at") > F.lit(watermark))
            after_wm = df.count()
            print(f"  Incremental filter applied: {total_bronze:,} → {after_wm:,} rows since last run")
            total_bronze = after_wm

    # ── LATE-ARRIVAL DETECTION ──
    # A row is late-arriving if its order_date is older than the current date
    # but its updated_at is recent. Track these for partition-overwrite logic.
    late_rows = df.filter(
        F.col("order_date") < F.date_sub(F.current_date(), 1)
    )
    late_count = late_rows.count()
    if late_count > 0:
        late_partitions = late_rows.select("order_date").distinct().collect()
        late_dates = sorted(set(str(r["order_date"]) for r in late_partitions))
        print(f"  ⏰ Late-arriving rows detected: {late_count:,} affecting {len(late_dates)} past partitions")
        print(f"      Partitions to reprocess: {late_dates[:5]}{'...' if len(late_dates) > 5 else ''}")

    # ── Quarantine: NULL order_id or user_id ──
    quarantine_nulls = df.filter(
        F.col("order_id").isNull() |
        (F.trim(F.col("order_id")) == "") |
        F.col("user_id").isNull() |
        (F.trim(F.col("user_id")) == "")
    ).withColumn("_run_id", F.lit(run_id))
    null_count = quarantine_nulls.count()
    print(f"  Quarantined (null order_id/user_id): {null_count:,}")

    if null_count > 0:
        quarantine_path = os.path.join(silver_path, "quarantine", "orders_null_keys")
        quarantine_nulls.withColumn("_rejection_reason", F.lit("NULL_KEY")).write.mode("append").parquet(quarantine_path)

    # Keep valid rows only
    df_valid = df.filter(
        F.col("order_id").isNotNull() &
        (F.trim(F.col("order_id")) != "") &
        F.col("user_id").isNotNull() &
        (F.trim(F.col("user_id")) != "")
    )

    # ── REFERENTIAL INTEGRITY: check user_id exists in silver_users ──
    silver_users_path = os.path.join(silver_path, "silver_users")
    try:
        valid_users = spark.read.parquet(silver_users_path).select("user_id").distinct()
        orphan_orders = df_valid.join(valid_users, "user_id", "left_anti")
        orphan_count = orphan_orders.count()
        if orphan_count > 0:
            print(f"  🔗 Orphan orders (user_id not in silver_users): {orphan_count:,}")
            quarantine_path = os.path.join(silver_path, "quarantine", "orders_orphan_user")
            (orphan_orders
                .withColumn("_run_id", F.lit(run_id))
                .withColumn("_rejection_reason", F.lit("ORPHAN_USER"))
                .write.mode("append").parquet(quarantine_path))
            df_valid = df_valid.join(valid_users, "user_id", "inner")
    except Exception:
        print(f"  🔗 No silver_users yet — skipping referential integrity check (process users first)")

    # ── Deduplicate on order_id (keep latest updated_at) ──
    from pyspark.sql.window import Window
    dedup_window = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
    df_deduped = (
        df_valid
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )
    dedup_count = df_valid.count() - df_deduped.count()
    print(f"  Duplicates removed: {dedup_count:,}")

    # ── Validate: total_amount > 0 ──
    df_clean = df_deduped.filter(F.col("total_amount").cast(DoubleType()) > 0)
    invalid_amount = df_deduped.count() - df_clean.count()
    if invalid_amount > 0:
        print(f"  Invalid amounts removed: {invalid_amount:,}")

    # ── Stamp provenance metadata on every row ──
    df_silver = (
        df_clean
        .withColumn("total_amount", F.col("total_amount").cast(DoubleType()))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_pipeline_version", F.lit(PIPELINE_VERSION))
        .withColumn("_source_file", F.lit("orders.csv"))
        .withColumn("_processed_at", F.current_timestamp())
    )

    # ── PARTITION OVERWRITE (handles late-arriving data safely) ──
    # spark.sql.sources.partitionOverwriteMode=dynamic means only the partitions
    # present in our new data get replaced — older partitions are left alone.
    # This lets us re-process late-arriving rows into their correct date partition.
    df_silver.write.mode("overwrite").partitionBy("order_date").parquet(silver_orders_path)

    silver_count = df_silver.count()
    print(f"  ✅ Silver orders written: {silver_count:,}")
    print(f"     run_id: {run_id}")

    return df_silver, {"bronze": total_bronze, "silver": silver_count, "quarantined": null_count}


# ══════════════════════════════════════════════════════════════════════════════
# 2. USERS — PII Masking
# ══════════════════════════════════════════════════════════════════════════════
def process_users(spark, bronze_path, silver_path, run_id, incremental=True):
    """Bronze users.csv → Silver silver_users with PII masking + watermark."""
    print("\n" + "=" * 60)
    print("👤 Processing USERS: Bronze → Silver (PII Masking)")
    print("=" * 60)

    users_path = os.path.join(bronze_path, "postgresql", "users.csv")
    df = spark.read.option("header", True).option("inferSchema", True).csv(users_path)

    total_bronze = df.count()
    print(f"  Bronze rows read: {total_bronze:,}")

    # Cast timestamps first (needed for watermark)
    df = (df
        .withColumn("updated_at", F.to_timestamp(F.col("updated_at")))
        .withColumn("created_at", F.to_timestamp(F.col("created_at")))
    )

    silver_users_path = os.path.join(silver_path, "silver_users")
    if incremental:
        watermark = get_watermark(spark, silver_users_path, "updated_at")
        if watermark is not None:
            df = df.filter(F.col("updated_at") > F.lit(watermark))
            total_bronze = df.count()
            print(f"  Incremental filter applied: {total_bronze:,} rows since last run")

    # ── PII Masking ──
    df_masked = (
        df
        .withColumn("email_hash", F.sha2(F.lower(F.trim(F.col("email"))), 256))
        .withColumn("phone_hash", F.sha2(F.col("phone"), 256))
        .withColumn("name_hash", F.sha2(F.concat_ws(" ", F.col("first_name"), F.col("last_name")), 256))
        .withColumn("email_valid", F.col("email").rlike(r'^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$'))
        .drop("email", "phone", "first_name", "last_name")
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_pipeline_version", F.lit(PIPELINE_VERSION))
        .withColumn("_source_file", F.lit("users.csv"))
        .withColumn("_processed_at", F.current_timestamp())
    )

    invalid_emails = df_masked.filter(~F.col("email_valid")).count()
    print(f"  Malformed emails flagged: {invalid_emails:,}")

    df_masked.write.mode("overwrite").parquet(silver_users_path)
    silver_count = df_masked.count()
    print(f"  ✅ Silver users written: {silver_count:,}")

    return df_masked, {"bronze": total_bronze, "silver": silver_count, "quarantined": 0}


# ══════════════════════════════════════════════════════════════════════════════
# 3. PAYMENTS — Flatten JSON + Validate
# ══════════════════════════════════════════════════════════════════════════════
def process_payments(spark, bronze_path, silver_path, run_id, incremental=True):
    """Bronze payments.ndjson → Silver silver_payments with watermark + orphan check."""
    print("\n" + "=" * 60)
    print("💳 Processing PAYMENTS: Bronze → Silver")
    print("=" * 60)

    payments_path = os.path.join(bronze_path, "stripe_api", "payments.ndjson")
    df = spark.read.json(payments_path)

    total_bronze = df.count()
    print(f"  Bronze rows read: {total_bronze:,}")

    # Cast the payment timestamp upfront (needed for watermark)
    df = df.withColumn("payment_ts_casted", F.to_timestamp(F.col("created_iso")))

    silver_payments_path = os.path.join(silver_path, "silver_payments")
    if incremental:
        watermark = get_watermark(spark, silver_payments_path, "payment_timestamp")
        if watermark is not None:
            df = df.filter(F.col("payment_ts_casted") > F.lit(watermark))
            total_bronze = df.count()
            print(f"  Incremental filter applied: {total_bronze:,} rows since last run")
    df = df.drop("payment_ts_casted")

    # ── Flatten and transform ──
    df_flat = (
        df
        .select(
            F.col("id").alias("charge_id"),
            F.col("payment_intent"),
            F.col("order_id"),
            # Convert cents → dollars
            (F.col("amount") / 100).cast(DoubleType()).alias("amount_dollars"),
            F.col("currency"),
            F.col("payment_method"),
            F.col("status"),
            F.col("customer_id").alias("user_id"),
            F.to_timestamp(F.col("created_iso")).alias("payment_timestamp"),
            # Flatten nested metadata
            F.col("metadata.order_id").alias("metadata_order_id"),
            F.col("metadata.source").alias("payment_source"),
            # Card details (nullable for non-card payments)
            F.col("card_last4"),
            F.col("card_brand"),
            F.col("risk_score").cast(IntegerType()),
            # Hash receipt email (PII)
            F.sha2(F.col("receipt_email"), 256).alias("receipt_email_hash"),
        )
        .withColumn("_processed_at", F.current_timestamp())
    )

    # ── Deduplicate on charge_id ──
    from pyspark.sql.window import Window
    dedup_window = Window.partitionBy("charge_id").orderBy(F.col("payment_timestamp").desc())
    df_deduped = (
        df_flat
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )

    dedup_count = df_flat.count() - df_deduped.count()
    if dedup_count > 0:
        print(f"  Duplicate charge_ids removed: {dedup_count:,}")

    # ── Split payment detection ──
    split_orders = (
        df_deduped.groupBy("order_id").count().filter(F.col("count") > 1).count()
    )
    print(f"  Split-payment orders detected: {split_orders:,}")

    # ── REFERENTIAL INTEGRITY: payments must reference existing orders ──
    silver_orders_path = os.path.join(silver_path, "silver_orders")
    orphan_count = 0
    try:
        valid_orders = spark.read.parquet(silver_orders_path).select("order_id").distinct()
        orphan_payments = df_deduped.join(valid_orders, "order_id", "left_anti")
        orphan_count = orphan_payments.count()
        if orphan_count > 0:
            print(f"  🔗 Orphan payments (order_id not in silver_orders): {orphan_count:,}")
            quarantine_path = os.path.join(silver_path, "quarantine", "payments_orphan_order")
            (orphan_payments
                .withColumn("_run_id", F.lit(run_id))
                .withColumn("_rejection_reason", F.lit("ORPHAN_ORDER"))
                .write.mode("append").parquet(quarantine_path))
            df_deduped = df_deduped.join(valid_orders, "order_id", "inner")
    except Exception:
        print(f"  🔗 No silver_orders yet — skipping referential integrity check")

    # ── Stamp provenance metadata ──
    df_silver = (df_deduped
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_pipeline_version", F.lit(PIPELINE_VERSION))
        .withColumn("_source_file", F.lit("payments.ndjson"))
    )

    silver_payments_path_final = os.path.join(silver_path, "silver_payments")
    df_silver.write.mode("overwrite").parquet(silver_payments_path_final)

    silver_count = df_silver.count()
    print(f"  ✅ Silver payments written: {silver_count:,}")
    print(f"     run_id: {run_id}")

    return df_silver, {"bronze": total_bronze, "silver": silver_count, "quarantined": orphan_count}


# ══════════════════════════════════════════════════════════════════════════════
# 4. FRAUD FLAGS — Validate CSVs + Reject Corrupt
# ══════════════════════════════════════════════════════════════════════════════
def _list_csv_files(fraud_dir):
    """List CSV files from either local filesystem or S3."""
    if fraud_dir.startswith("s3a://") or fraud_dir.startswith("s3://"):
        import boto3
        # Parse s3a://bucket/prefix into bucket and prefix
        path = fraud_dir.replace("s3a://", "").replace("s3://", "")
        bucket = path.split("/")[0]
        prefix = "/".join(path.split("/")[1:])
        if not prefix.endswith("/"):
            prefix += "/"

        s3 = boto3.client("s3")
        paginator = s3.get_paginator("list_objects_v2")
        csv_files = []
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                filename = key.split("/")[-1]
                if filename.endswith(".csv"):
                    csv_files.append(filename)
        return sorted(csv_files)
    else:
        return sorted([f for f in os.listdir(fraud_dir) if f.endswith('.csv')])


def _md5_file(filepath):
    """Compute MD5 hash of a file from local filesystem or S3."""
    if filepath.startswith("s3a://") or filepath.startswith("s3://"):
        import boto3
        path = filepath.replace("s3a://", "").replace("s3://", "")
        bucket = path.split("/")[0]
        key = "/".join(path.split("/")[1:])

        s3 = boto3.client("s3")
        obj = s3.get_object(Bucket=bucket, Key=key)
        file_hash = hashlib.md5(obj["Body"].read()).hexdigest()
        return file_hash
    else:
        with open(filepath, 'rb') as fh:
            return hashlib.md5(fh.read()).hexdigest()


def process_fraud_flags(spark, bronze_path, silver_path, run_id):
    """Bronze fraud_flags/*.csv → Silver silver_fraud_flags with orphan check + run_id."""
    print("\n" + "=" * 60)
    print("🚨 Processing FRAUD FLAGS: Bronze → Silver")
    print("=" * 60)

    fraud_dir = os.path.join(bronze_path, "sftp_fraud_flags")

    expected_columns = [
        "flag_id", "order_id", "user_id", "flag_type", "risk_score",
        "reason", "flagged_amount", "flagged_at", "reviewed", "reviewer_notes"
    ]

    valid_dfs = []
    rejected_files = []
    seen_hashes = set()

    # List CSV files (works for both local and S3)
    csv_files = _list_csv_files(fraud_dir)
    total_files = len(csv_files)

    for filename in csv_files:
        filepath = fraud_dir + "/" + filename

        # ── MD5 dedup check ──
        try:
            file_hash = _md5_file(filepath)
        except Exception as e:
            rejected_files.append((filename, "READ_ERROR", str(e)))
            continue

        if file_hash in seen_hashes:
            rejected_files.append((filename, "DUPLICATE", file_hash))
            continue
        seen_hashes.add(file_hash)

        # ── Schema validation ──
        try:
            df_file = (
                spark.read
                .option("header", True)
                .option("mode", "PERMISSIVE")
                .csv(filepath)
            )

            actual_cols = df_file.columns
            if len(actual_cols) != len(expected_columns):
                rejected_files.append((
                    filename, "SCHEMA_MISMATCH",
                    f"Expected {len(expected_columns)} cols, got {len(actual_cols)}"
                ))
                continue

            # Check for completely empty rows
            df_file = df_file.filter(
                F.col("flag_id").isNotNull() &
                (F.trim(F.col("flag_id")) != "")
            )

            if df_file.count() > 0:
                valid_dfs.append(df_file)

        except Exception as e:
            rejected_files.append((filename, "READ_ERROR", str(e)))

    print(f"  Total CSV files found: {total_files}")
    print(f"  Valid files: {len(valid_dfs)}")
    print(f"  Rejected files: {len(rejected_files)}")

    for fname, reason, detail in rejected_files:
        print(f"    ✗ {fname}: {reason} — {detail}")

    if not valid_dfs:
        print("  ⚠️ No valid fraud flag files to process")
        return None

    # ── Union all valid files ──
    df_combined = valid_dfs[0]
    for df_next in valid_dfs[1:]:
        df_combined = df_combined.unionByName(df_next, allowMissingColumns=True)

    # ── Cast types ──
    df_silver = (
        df_combined
        .withColumn("risk_score", F.col("risk_score").cast(IntegerType()))
        .withColumn("flagged_amount", F.col("flagged_amount").cast(DoubleType()))
        .withColumn("flagged_at", F.to_timestamp(F.col("flagged_at")))
        .withColumn("reviewed", F.col("reviewed").cast(BooleanType()))
        .withColumn("flag_date", F.to_date(F.col("flagged_at")))
    )

    # ── REFERENTIAL INTEGRITY: flags must reference existing orders ──
    silver_orders_path = os.path.join(silver_path, "silver_orders")
    orphan_flag_count = 0
    try:
        valid_orders = spark.read.parquet(silver_orders_path).select("order_id").distinct()
        orphan_flags = df_silver.join(valid_orders, "order_id", "left_anti")
        orphan_flag_count = orphan_flags.count()
        if orphan_flag_count > 0:
            print(f"  🔗 Orphan fraud flags (order_id not in silver_orders): {orphan_flag_count:,}")
            quarantine_path = os.path.join(silver_path, "quarantine", "fraud_flags_orphan_order")
            (orphan_flags
                .withColumn("_run_id", F.lit(run_id))
                .withColumn("_rejection_reason", F.lit("ORPHAN_ORDER"))
                .write.mode("append").parquet(quarantine_path))
            df_silver = df_silver.join(valid_orders, "order_id", "inner")
    except Exception:
        print(f"  🔗 No silver_orders yet — skipping referential integrity check")

    # ── Stamp provenance ──
    df_silver = (df_silver
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_pipeline_version", F.lit(PIPELINE_VERSION))
        .withColumn("_source_file", F.lit("fraud_flags_*.csv"))
        .withColumn("_processed_at", F.current_timestamp())
    )

    # ── Write Silver (partition overwrite — safe for late-arriving files) ──
    output_path = os.path.join(silver_path, "silver_fraud_flags")
    df_silver.write.mode("overwrite").partitionBy("flag_date").parquet(output_path)

    # Write rejection log with run_id
    if rejected_files:
        reject_path = os.path.join(silver_path, "quarantine", "fraud_rejected_files")
        reject_df = spark.createDataFrame(
            [(f, r, d, run_id, datetime.now(timezone.utc).isoformat()) for f, r, d in rejected_files],
            ["filename", "rejection_reason", "detail", "_run_id", "rejected_at"]
        )
        reject_df.write.mode("append").parquet(reject_path)

    silver_count = df_silver.count()
    print(f"  ✅ Silver fraud flags written: {silver_count:,}")
    print(f"     run_id: {run_id}")

    return {"bronze": silver_count + orphan_flag_count, "silver": silver_count, "quarantined": orphan_flag_count + len(rejected_files)}


# ══════════════════════════════════════════════════════════════════════════════
# 5. ORDER ITEMS — Validate + Pass Through
# ══════════════════════════════════════════════════════════════════════════════
def process_order_items(spark, bronze_path, silver_path, run_id, incremental=True):
    """Bronze order_items.csv → Silver silver_order_items with orphan check + run_id."""
    print("\n" + "=" * 60)
    print("📋 Processing ORDER ITEMS: Bronze → Silver")
    print("=" * 60)

    items_path = os.path.join(bronze_path, "postgresql", "order_items.csv")
    df = spark.read.option("header", True).option("inferSchema", True).csv(items_path)

    total_bronze = df.count()
    print(f"  Bronze rows read: {total_bronze:,}")

    # ── REFERENTIAL INTEGRITY: items must reference existing orders ──
    silver_orders_path = os.path.join(silver_path, "silver_orders")
    orphan_count = 0
    try:
        valid_orders = spark.read.parquet(silver_orders_path).select("order_id").distinct()
        orphan_items = df.join(valid_orders, "order_id", "left_anti")
        orphan_count = orphan_items.count()
        if orphan_count > 0:
            print(f"  🔗 Orphan order items (order_id not in silver_orders): {orphan_count:,}")
            quarantine_path = os.path.join(silver_path, "quarantine", "order_items_orphan_order")
            (orphan_items
                .withColumn("_run_id", F.lit(run_id))
                .withColumn("_rejection_reason", F.lit("ORPHAN_ORDER"))
                .write.mode("append").parquet(quarantine_path))
            df = df.join(valid_orders, "order_id", "inner")
    except Exception:
        print(f"  🔗 No silver_orders yet — skipping referential integrity check")

    # ── Validate line totals ──
    df_validated = (
        df
        .withColumn("quantity", F.col("quantity").cast(IntegerType()))
        .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
        .withColumn("line_total", F.col("line_total").cast(DoubleType()))
        .withColumn("calculated_total", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("total_valid", F.abs(F.col("line_total") - F.col("calculated_total")) < 0.01)
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_pipeline_version", F.lit(PIPELINE_VERSION))
        .withColumn("_source_file", F.lit("order_items.csv"))
        .withColumn("_processed_at", F.current_timestamp())
    )

    mismatches = df_validated.filter(~F.col("total_valid")).count()
    if mismatches > 0:
        print(f"  ⚠️ Line total mismatches flagged: {mismatches:,}")

    output_path = os.path.join(silver_path, "silver_order_items")
    df_validated.drop("calculated_total").write.mode("overwrite").parquet(output_path)
    silver_count = df_validated.count()
    print(f"  ✅ Silver order items written: {silver_count:,}")
    print(f"     run_id: {run_id}")

    return df_validated, {"bronze": total_bronze, "silver": silver_count, "quarantined": orphan_count}


# ══════════════════════════════════════════════════════════════════════════════
# SUMMARY REPORT
# ══════════════════════════════════════════════════════════════════════════════
def print_summary(silver_path, run_id=None):
    """Print final summary of Silver layer."""
    print("\n" + "═" * 60)
    print("📊 BRONZE → SILVER COMPLETE")
    print("═" * 60)
    print(f"  Output:    {silver_path}")
    print(f"  run_id:    {run_id}")
    print(f"  Timestamp: {datetime.now(timezone.utc).isoformat()}")
    print()
    print("  Silver tables created:")
    print("    ✓ silver_orders        — deduplicated, validated")
    print("    ✓ silver_users         — PII masked (SHA-256)")
    print("    ✓ silver_payments      — flattened JSON, cents→dollars")
    print("    ✓ silver_fraud_flags   — schema validated, file deduped")
    print("    ✓ silver_order_items   — line totals validated")
    print()
    print("  Quarantine tables:")
    print("    ✓ quarantine/orders_null_keys")
    print("    ✓ quarantine/fraud_rejected_files")
    print()
    print("  DQ checks applied:")
    print("    ✓ NULL rejection (order_id, user_id)")
    print("    ✓ Duplicate removal (order_id, charge_id)")
    print("    ✓ Email format validation")
    print("    ✓ Amount > 0 validation")
    print("    ✓ CSV schema validation")
    print("    ✓ File-level MD5 dedup")
    print("    ✓ Line total consistency check")


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
def main():
    parser = argparse.ArgumentParser(description="Bronze → Silver PySpark ETL")
    parser.add_argument("--bronze-path", required=True, help="Path to Bronze data")
    parser.add_argument("--silver-path", required=True, help="Path to write Silver data")
    parser.add_argument("--full-refresh", action="store_true", help="Disable incremental (watermark) — reprocess everything")
    args = parser.parse_args()

    run_id = generate_run_id()
    incremental = not args.full_refresh

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("═" * 60)
    print("🔄 BRONZE → SILVER TRANSFORMATION")
    print(f"   Bronze:      {args.bronze_path}")
    print(f"   Silver:      {args.silver_path}")
    print(f"   run_id:      {run_id}")
    print(f"   version:     {PIPELINE_VERSION}")
    print(f"   mode:        {'INCREMENTAL (watermark)' if incremental else 'FULL REFRESH'}")
    print(f"   started:     {datetime.now(timezone.utc).isoformat()}")
    print("═" * 60)

    row_counts = {}
    source_files = {
        "orders": "orders.csv",
        "users": "users.csv",
        "payments": "payments.ndjson",
        "fraud_flags": "fraud_flags_*.csv",
        "order_items": "order_items.csv",
    }

    try:
        # Users FIRST so orders can check referential integrity against silver_users
        _, row_counts["users"] = process_users(spark, args.bronze_path, args.silver_path, run_id, incremental)
        _, row_counts["orders"] = process_orders(spark, args.bronze_path, args.silver_path, run_id, incremental)
        _, row_counts["payments"] = process_payments(spark, args.bronze_path, args.silver_path, run_id, incremental)
        row_counts["fraud_flags"] = process_fraud_flags(spark, args.bronze_path, args.silver_path, run_id) or {}
        _, row_counts["order_items"] = process_order_items(spark, args.bronze_path, args.silver_path, run_id, incremental)

        # Write run metadata (for lineage + observability)
        write_run_metadata(spark, args.silver_path, run_id, source_files, row_counts)
        print_summary(args.silver_path, run_id)
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
