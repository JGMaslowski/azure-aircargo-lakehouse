from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from aircargo.data_quality import split_cargo_quarantine

CARGO_SCHEMA = StructType(
    [
        StructField("manifest_id", StringType(), True),
        StructField("origin_iata", StringType(), True),
        StructField("destination_iata", StringType(), True),
        StructField("total_weight_kg", DoubleType(), True),
        StructField("declared_value_usd", DoubleType(), True),
    ]
)


def test_split_cargo_quarantine_routes_valid_and_invalid_rows(spark):
    rows = [
        # Valid record
        ("M-001", "WAW", "FRA", 1200.0, 50000.0),
        # Valid record with missing declared value (allowed)
        ("M-002", "FRA", "JFK", 850.5, None),
        # Invalid weight (<= 0)
        ("M-003", "WAW", "LHR", 0.0, 10000.0),
        # Negative declared value
        ("M-004", "WAW", "AMS", 500.0, -100.0),
        # Same origin and destination station
        ("M-005", "FRA", "FRA", 300.0, 5000.0),
        # Missing manifest_id + negative weight (two errors in one row)
        (None, "WAW", "CDG", -10.0, 2000.0),
    ]
    df = spark.createDataFrame(rows, schema=CARGO_SCHEMA)

    valid_df, quarantine_df = split_cargo_quarantine(df)

    valid_ids = {row["manifest_id"] for row in valid_df.collect()}
    assert valid_ids == {"M-001", "M-002"}
    assert "dq_error_reason" not in valid_df.columns
    assert "_quarantined_at_utc" not in valid_df.columns

    quarantined = {row["manifest_id"]: row["dq_error_reason"] for row in quarantine_df.collect()}
    assert quarantined == {
        "M-003": "INVALID_WEIGHT",
        "M-004": "NEGATIVE_DECLARED_VALUE",
        "M-005": "SAME_ORIGIN_DESTINATION",
        None: "MISSING_MANIFEST_ID; INVALID_WEIGHT",
    }
    assert "_quarantined_at_utc" in quarantine_df.columns


def test_split_cargo_quarantine_all_valid_returns_empty_quarantine(spark):
    rows = [("M-010", "WAW", "ORD", 420.0, 12000.0)]
    df = spark.createDataFrame(rows, schema=CARGO_SCHEMA)

    valid_df, quarantine_df = split_cargo_quarantine(df)

    assert valid_df.count() == 1
    assert quarantine_df.count() == 0
