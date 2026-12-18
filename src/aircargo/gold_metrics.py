"""Pure PySpark business KPI and risk-scoring transformations for the Gold layer."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

DEFAULT_FUEL_LITERS_PER_TON_KM = 0.42
DEFAULT_CO2_KG_PER_FUEL_LITER = 2.52


def classify_shipment_risk(df: DataFrame) -> DataFrame:
    """Add weather exposure flags and tiered shipment risk classification."""
    has_weather = F.coalesce(F.col("origin_is_severe_weather"), F.lit(False)) | F.coalesce(
        F.col("dest_is_severe_weather"), F.lit(False)
    )
    cold_chain_risk = F.coalesce(F.col("temp_controlled_required"), F.lit(False)) & has_weather

    risk_tier = (
        F.when(cold_chain_risk, F.lit("CRITICAL"))
        .when((F.col("priority_level") == "CRITICAL") & has_weather, F.lit("CRITICAL"))
        .when(has_weather, F.lit("HIGH"))
        .when(
            F.coalesce(F.col("temp_controlled_required"), F.lit(False))
            | (F.col("declared_value_usd") >= 500000.0),
            F.lit("ELEVATED"),
        )
        .otherwise(F.lit("STANDARD"))
    )

    return (
        df.withColumn("has_weather_risk", has_weather)
        .withColumn("is_cold_chain_at_risk", cold_chain_risk)
        .withColumn("shipment_risk_tier", risk_tier)
    )


def calculate_route_fuel_and_co2(
    df: DataFrame,
    fuel_liters_per_ton_km: float = DEFAULT_FUEL_LITERS_PER_TON_KM,
    co2_kg_per_fuel_liter: float = DEFAULT_CO2_KG_PER_FUEL_LITER,
) -> DataFrame:
    """Estimate Jet A-1 fuel burn (liters) and CO2 emissions (kg) using RTK proxy."""
    ton_km = F.coalesce(F.col("route_distance_km"), F.lit(0.0)) * (
        F.coalesce(F.col("total_weight_kg"), F.lit(0.0)) / F.lit(1000.0)
    )
    fuel_liters = ton_km * F.lit(fuel_liters_per_ton_km)
    co2_kg = fuel_liters * F.lit(co2_kg_per_fuel_liter)

    return df.withColumn("estimated_fuel_burn_liters", F.round(fuel_liters, 1)).withColumn(
        "estimated_co2_kg", F.round(co2_kg, 1)
    )


def score_h3_corridor_risk(df: DataFrame) -> DataFrame:
    """Calculate weighted 0-100 corridor risk score and alert level per H3 cell."""
    severe_pct = F.when(
        F.col("telemetry_events") > 0,
        F.round(
            F.lit(100.0) * F.col("severe_weather_events") / F.col("telemetry_events"),
            1,
        ),
    ).otherwise(F.lit(0.0))

    weather_component = F.when(
        F.col("telemetry_events") > 0,
        F.lit(50.0) * F.col("severe_weather_events") / F.col("telemetry_events"),
    ).otherwise(F.lit(0.0))

    cold_chain_component = F.when(F.col("cold_chain_events") > 0, F.lit(30.0)).otherwise(F.lit(0.0))

    cargo_value_component = (
        F.when(F.col("total_tracked_cargo_value_usd") >= 500000.0, F.lit(20.0))
        .when(F.col("total_tracked_cargo_value_usd") > 0.0, F.lit(10.0))
        .otherwise(F.lit(0.0))
    )

    score = F.round(weather_component + cold_chain_component + cargo_value_component, 1)

    level = (
        F.when(score >= 60.0, F.lit("CRITICAL"))
        .when(score >= 30.0, F.lit("ELEVATED"))
        .otherwise(F.lit("NORMAL"))
    )

    return (
        df.withColumn("severe_weather_pct", severe_pct)
        .withColumn("corridor_risk_score", score)
        .withColumn("corridor_risk_level", level)
    )
