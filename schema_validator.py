"""
Schema Validator — loads schema contracts from schemas/ and produces PySpark StructTypes.
Used by bronze_to_silver.py for strict schema enforcement at ingestion.
"""
import json
import os
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, LongType,
    TimestampType, DateType, BooleanType, MapType
)

TYPE_MAP = {
    "string":    StringType(),
    "integer":   IntegerType(),
    "long":      LongType(),
    "double":    DoubleType(),
    "boolean":   BooleanType(),
    "timestamp": TimestampType(),
    "date":      DateType(),
    "struct":    MapType(StringType(), StringType()),  # approximation for nested
}


def load_schema(name, schemas_dir=None):
    """Load a schema contract JSON and return both the raw dict and a PySpark StructType."""
    if schemas_dir is None:
        schemas_dir = os.path.join(os.path.dirname(__file__), "schemas")

    path = os.path.join(schemas_dir, f"{name}_v1.json")
    with open(path) as f:
        contract = json.load(f)

    spark_fields = []
    for field in contract["fields"]:
        spark_type = TYPE_MAP.get(field["type"])
        if spark_type is None:
            raise ValueError(f"Unknown type {field['type']} in schema {name}")
        spark_fields.append(StructField(field["name"], spark_type, field["nullable"]))

    return contract, StructType(spark_fields)


def detect_schema_drift(actual_columns, expected_schema):
    """Compare actual columns read from a file against the expected schema.
    Returns (missing, extra, ok)."""
    expected_names = [f.name for f in expected_schema.fields]
    missing = [c for c in expected_names if c not in actual_columns]
    extra = [c for c in actual_columns if c not in expected_names]
    return missing, extra, (not missing and not extra)


def get_pii_fields(name, schemas_dir=None):
    """Return list of PII-tagged field names — used by PII masking step."""
    contract, _ = load_schema(name, schemas_dir)
    return [f["name"] for f in contract["fields"] if f.get("pii")]
