"""Unit tests for Gold layer KPI metrics and risk-scoring transformations."""

from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import types as T

from aircargo.gold_metrics import (
    calculate_route_fuel_and_co2,
    classify_shipment_risk,
    score_h3_corridor_risk,
)


def test_classify_shipment_risk_covers_all_tiers_and_nulls(spark):
    source_schema = T.StructType(
        [
            T.StructField("manifest_id", T.StringType(), True),
            T.StructField("origin_is_severe_weather", T.BooleanType(), True),
            T.StructField("dest_is_severe_weather", T.BooleanType(), True),
            T.StructField("temp_controlled_required", T.BooleanType(), True),
            T.StructField("priority_level", T.StringType(), True),
            T.StructField("declared_value_usd", T.DoubleType(), True),
        ]
    )
    source_df = spark.createDataFrame(
        [
            ("S1", True, False, True, "STANDARD", 10000.0),
            ("S2", False, True, False, "CRITICAL", 10000.0),
            ("S3", True, False, False, "STANDARD", 10000.0),
            ("S4", False, False, True, "STANDARD", 10000.0),
            ("S5", False, False, False, "STANDARD", 500000.0),
            ("S6", None, None, None, "STANDARD", 25000.0),
        ],
        schema=source_schema,
    )

    actual_df = classify_shipment_risk(source_df).select(
        "manifest_id",
        "has_weather_risk",
        "is_cold_chain_at_risk",
        "shipment_risk_tier",
    )

    expected_schema = T.StructType(
        [
            T.StructField("manifest_id", T.StringType(), True),
            T.StructField("has_weather_risk", T.BooleanType(), True),
            T.StructField("is_cold_chain_at_risk", T.BooleanType(), True),
            T.StructField("shipment_risk_tier", T.StringType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [
            ("S1", True, True, "CRITICAL"),
            ("S2", True, False, "CRITICAL"),
            ("S3", True, False, "HIGH"),
            ("S4", False, False, "ELEVATED"),
            ("S5", False, False, "ELEVATED"),
            ("S6", False, False, "STANDARD"),
        ],
        schema=expected_schema,
    )

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)


def test_calculate_route_fuel_and_co2_handles_standard_and_null_inputs(spark):
    source_schema = T.StructType(
        [
            T.StructField("route_code", T.StringType(), True),
            T.StructField("route_distance_km", T.DoubleType(), True),
            T.StructField("total_weight_kg", T.DoubleType(), True),
        ]
    )
    source_df = spark.createDataFrame(
        [
            ("WAW-FRA", 1000.0, 2000.0),
            ("ORD-CDG", None, 5000.0),
        ],
        schema=source_schema,
    )

    actual_df = calculate_route_fuel_and_co2(source_df).select(
        "route_code",
        "estimated_fuel_burn_liters",
        "estimated_co2_kg",
    )

    expected_schema = T.StructType(
        [
            T.StructField("route_code", T.StringType(), True),
            T.StructField("estimated_fuel_burn_liters", T.DoubleType(), True),
            T.StructField("estimated_co2_kg", T.DoubleType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [
            ("WAW-FRA", 840.0, 2116.8),
            ("ORD-CDG", 0.0, 0.0),
        ],
        schema=expected_schema,
    )

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)


def test_score_h3_corridor_risk_calculates_levels_and_zero_events_safely(spark):
    source_schema = T.StructType(
        [
            T.StructField("h3_cell_res5", T.StringType(), True),
            T.StructField("telemetry_events", T.LongType(), True),
            T.StructField("severe_weather_events", T.LongType(), True),
            T.StructField("cold_chain_events", T.LongType(), True),
            T.StructField("total_tracked_cargo_value_usd", T.DoubleType(), True),
        ]
    )
    source_df = spark.createDataFrame(
        [
            ("851f53cbfffffff", 4, 2, 1, 600000.0),
            ("851f53cffffffff", 2, 1, 0, 100000.0),
            ("851f53c7fffffff", 0, 0, 0, 0.0),
        ],
        schema=source_schema,
    )

    actual_df = score_h3_corridor_risk(source_df).select(
        "h3_cell_res5",
        "severe_weather_pct",
        "corridor_risk_score",
        "corridor_risk_level",
    )

    expected_schema = T.StructType(
        [
            T.StructField("h3_cell_res5", T.StringType(), True),
            T.StructField("severe_weather_pct", T.DoubleType(), True),
            T.StructField("corridor_risk_score", T.DoubleType(), True),
            T.StructField("corridor_risk_level", T.StringType(), True),
        ]
    )
    expected_df = spark.createDataFrame(
        [
            ("851f53cbfffffff", 50.0, 75.0, "CRITICAL"),
            ("851f53cffffffff", 50.0, 35.0, "ELEVATED"),
            ("851f53c7fffffff", 0.0, 0.0, "NORMAL"),
        ],
        schema=expected_schema,
    )

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)
