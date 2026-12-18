"""Unit tests for Silver layer PySpark transformations and DQ gates."""

from datetime import date, datetime, timezone

import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import types as T

from aircargo.silver_transforms import (
    deduplicate_latest,
    transform_airports,
    transform_cargo_manifests,
    transform_weather,
    validate_cargo_dq,
)


def test_deduplicate_latest_keeps_newest_and_breaks_ties(spark):
    schema = T.StructType(
        [
            T.StructField("airport_iata", T.StringType(), True),
            T.StructField("city", T.StringType(), True),
            T.StructField("_bronze_ingest_timestamp", T.TimestampType(), True),
        ]
    )
    t1 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)

    source_df = spark.createDataFrame(
        [
            ("WAW", "Old Warsaw", t1),
            ("WAW", "New Warsaw", t2),
            ("FRA", "Frankfurt B", t2),
            ("FRA", "Frankfurt A", t2),
        ],
        schema=schema,
    )

    actual_df = deduplicate_latest(
        source_df,
        pk_col="airport_iata",
        order_col="_bronze_ingest_timestamp",
        tie_breaker_col="city",
    )

    expected_df = spark.createDataFrame(
        [
            ("WAW", "New Warsaw", t2),
            ("FRA", "Frankfurt A", t2),
        ],
        schema=schema,
    )

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)


def test_transform_airports_cleans_strings_and_drops_rescued(spark):
    ingest_ts = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    source_schema = T.StructType(
        [
            T.StructField("airport_iata", T.StringType(), True),
            T.StructField("airport_icao", T.StringType(), True),
            T.StructField("airport_name", T.StringType(), True),
            T.StructField("city", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("latitude", T.StringType(), True),
            T.StructField("longitude", T.StringType(), True),
            T.StructField("cargo_hub_tier", T.StringType(), True),
            T.StructField("_ingest_timestamp", T.TimestampType(), True),
            T.StructField("_rescued_data", T.StringType(), True),
        ]
    )

    source_df = spark.createDataFrame(
        [
            (
                " waw ",
                " epwa",
                " Chopin Airport ",
                " Warsaw ",
                " pl ",
                "52.1657",
                "20.9671",
                " regional ",
                ingest_ts,
                None,
            ),
            (
                "BAD",
                "XXXX",
                "Corrupt Row",
                "Nowhere",
                "XX",
                "0.0",
                "0.0",
                "TIER_3",
                ingest_ts,
                '{"extra_col": 123}',
            ),
        ],
        schema=source_schema,
    )

    actual_df = transform_airports(source_df)

    expected_schema = T.StructType(
        [
            T.StructField("airport_iata", T.StringType(), True),
            T.StructField("airport_icao", T.StringType(), True),
            T.StructField("airport_name", T.StringType(), True),
            T.StructField("city", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("latitude", T.DoubleType(), True),
            T.StructField("longitude", T.DoubleType(), True),
            T.StructField("cargo_hub_tier", T.StringType(), True),
            T.StructField("_bronze_ingest_timestamp", T.TimestampType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [
            (
                "WAW",
                "EPWA",
                "Chopin Airport",
                "Warsaw",
                "PL",
                52.1657,
                20.9671,
                "REGIONAL",
                ingest_ts,
            )
        ],
        schema=expected_schema,
    )

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)


def test_transform_weather_converts_knots_to_kmh(spark):
    ingest_ts = datetime(2026, 12, 1, 9, 0, 0, tzinfo=timezone.utc)
    obs_ts = datetime(2026, 12, 1, 8, 30, 0, tzinfo=timezone.utc)
    source_schema = T.StructType(
        [
            T.StructField("observation_id", T.StringType(), True),
            T.StructField("airport_iata", T.StringType(), True),
            T.StructField("observed_at_utc", T.StringType(), True),
            T.StructField("temperature_c", T.StringType(), True),
            T.StructField("wind_speed_kts", T.StringType(), True),
            T.StructField("visibility_km", T.StringType(), True),
            T.StructField("weather_condition", T.StringType(), True),
            T.StructField("is_severe_weather", T.StringType(), True),
            T.StructField("_ingest_timestamp", T.TimestampType(), True),
            T.StructField("_rescued_data", T.StringType(), True),
        ]
    )

    source_df = spark.createDataFrame(
        [
            (
                " obs-1 ",
                " fra ",
                "2026-12-01T08:30:00Z",
                "4.5",
                "10.0",
                "8.0",
                " storm ",
                "true",
                ingest_ts,
                None,
            ),
            (
                "obs-bad",
                "WAW",
                "2026-12-01T08:30:00Z",
                "1.0",
                "5.0",
                "10.0",
                "clear",
                "false",
                ingest_ts,
                '{"bad": true}',
            ),
        ],
        schema=source_schema,
    )

    actual_df = transform_weather(source_df)

    expected_schema = T.StructType(
        [
            T.StructField("observation_id", T.StringType(), True),
            T.StructField("airport_iata", T.StringType(), True),
            T.StructField("observed_at_utc", T.TimestampType(), True),
            T.StructField("temperature_c", T.DoubleType(), True),
            T.StructField("wind_speed_kts", T.DoubleType(), True),
            T.StructField("visibility_km", T.DoubleType(), True),
            T.StructField("weather_condition", T.StringType(), True),
            T.StructField("is_severe_weather", T.BooleanType(), True),
            T.StructField("_bronze_ingest_timestamp", T.TimestampType(), True),
            T.StructField("wind_speed_kmh", T.DoubleType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [("obs-1", "FRA", obs_ts, 4.5, 10.0, 8.0, "STORM", True, ingest_ts, 18.5)],
        schema=expected_schema,
    )

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)


def test_transform_cargo_manifests_derives_route_and_value_density(spark):
    ingest_ts = datetime(2026, 12, 1, 11, 0, 0, tzinfo=timezone.utc)
    created_ts = datetime(2026, 12, 1, 10, 15, 0, tzinfo=timezone.utc)
    source_schema = T.StructType(
        [
            T.StructField("manifest_id", T.StringType(), True),
            T.StructField("flight_callsign", T.StringType(), True),
            T.StructField("origin_iata", T.StringType(), True),
            T.StructField("destination_iata", T.StringType(), True),
            T.StructField("cargo_category", T.StringType(), True),
            T.StructField("priority_level", T.StringType(), True),
            T.StructField("total_weight_kg", T.StringType(), True),
            T.StructField("declared_value_usd", T.StringType(), True),
            T.StructField("temp_controlled_required", T.StringType(), True),
            T.StructField("shipper_email", T.StringType(), True),
            T.StructField("consignee_phone", T.StringType(), True),
            T.StructField("manifest_created_utc", T.StringType(), True),
            T.StructField("_ingest_timestamp", T.TimestampType(), True),
            T.StructField("_rescued_data", T.StringType(), True),
        ]
    )

    source_df = spark.createDataFrame(
        [
            (
                " M-001 ",
                " clx123 ",
                " waw ",
                " fra ",
                " pharma ",
                " critical ",
                "250.0",
                "10000.0",
                "true",
                "  Ops@Pharma.PL ",
                " +48123456789 ",
                "2026-12-01T10:15:00Z",
                ingest_ts,
                None,
            ),
            (
                "M-002",
                "CLX124",
                "ORD",
                "CDG",
                "GENERAL",
                "STANDARD",
                "0.0",
                "500.0",
                "false",
                "a@b.com",
                "+15551234",
                "2026-12-01T10:15:00Z",
                ingest_ts,
                None,
            ),
        ],
        schema=source_schema,
    )

    actual_df = transform_cargo_manifests(source_df).select(
        "manifest_id",
        "flight_callsign",
        "route_code",
        "shipper_email",
        "value_per_kg_usd",
        "manifest_created_utc",
        "manifest_date",
    )

    expected_schema = T.StructType(
        [
            T.StructField("manifest_id", T.StringType(), True),
            T.StructField("flight_callsign", T.StringType(), True),
            T.StructField("route_code", T.StringType(), True),
            T.StructField("shipper_email", T.StringType(), True),
            T.StructField("value_per_kg_usd", T.DoubleType(), True),
            T.StructField("manifest_created_utc", T.TimestampType(), True),
            T.StructField("manifest_date", T.DateType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [
            (
                "M-001",
                "CLX123",
                "WAW-FRA",
                "ops@pharma.pl",
                40.0,
                created_ts,
                date(2026, 12, 1),
            ),
            (
                "M-002",
                "CLX124",
                "ORD-CDG",
                "a@b.com",
                None,
                created_ts,
                date(2026, 12, 1),
            ),
        ],
        schema=expected_schema,
    )

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)


def test_validate_cargo_dq_passes_valid_rows(spark):
    schema = T.StructType(
        [
            T.StructField("manifest_id", T.StringType(), True),
            T.StructField("origin_iata", T.StringType(), True),
            T.StructField("destination_iata", T.StringType(), True),
            T.StructField("total_weight_kg", T.DoubleType(), True),
            T.StructField("declared_value_usd", T.DoubleType(), True),
        ]
    )
    valid_df = spark.createDataFrame(
        [("M-001", "WAW", "FRA", 500.0, 25000.0)],
        schema=schema,
    )

    result_df = validate_cargo_dq(valid_df)
    assert_df_equality(result_df, valid_df, ignore_nullable=True)


@pytest.mark.parametrize(
    "bad_row",
    [
        ("M-BAD-1", "WAW", "FRA", 0.0, 1000.0),
        ("M-BAD-2", "WAW", "FRA", None, 1000.0),
        ("M-BAD-3", "WAW", "FRA", 100.0, -50.0),
        ("M-BAD-4", "WAW", "WAW", 100.0, 1000.0),
    ],
)
def test_validate_cargo_dq_raises_on_invalid_business_rules(spark, bad_row):
    schema = T.StructType(
        [
            T.StructField("manifest_id", T.StringType(), True),
            T.StructField("origin_iata", T.StringType(), True),
            T.StructField("destination_iata", T.StringType(), True),
            T.StructField("total_weight_kg", T.DoubleType(), True),
            T.StructField("declared_value_usd", T.DoubleType(), True),
        ]
    )
    invalid_df = spark.createDataFrame([bad_row], schema=schema)

    with pytest.raises(ValueError, match="Cargo manifest DQ gate failed"):
        validate_cargo_dq(invalid_df)
