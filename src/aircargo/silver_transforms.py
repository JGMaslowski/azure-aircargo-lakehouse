"""Pure PySpark transformation and data-quality functions for the Silver layer."""

from typing import Optional

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

KNOTS_TO_KMH = 1.852


def deduplicate_latest(
    df: DataFrame,
    pk_col: str,
    order_col: str = "_bronze_ingest_timestamp",
    tie_breaker_col: Optional[str] = None,
) -> DataFrame:
    """Keep only the latest record per primary key using deterministic row numbering."""
    order_exprs = [F.col(order_col).desc()]
    if tie_breaker_col:
        order_exprs.append(F.col(tie_breaker_col).asc())

    dedup_window = Window.partitionBy(pk_col).orderBy(*order_exprs)
    return (
        df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def transform_airports(df: DataFrame) -> DataFrame:
    """Clean and standardize raw Bronze airport records for Silver."""
    return df.filter(F.col("_rescued_data").isNull()).select(
        F.upper(F.trim(F.col("airport_iata"))).alias("airport_iata"),
        F.upper(F.trim(F.col("airport_icao"))).alias("airport_icao"),
        F.trim(F.col("airport_name")).alias("airport_name"),
        F.trim(F.col("city")).alias("city"),
        F.upper(F.trim(F.col("country"))).alias("country"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.upper(F.trim(F.col("cargo_hub_tier"))).alias("cargo_hub_tier"),
        F.col("_ingest_timestamp").alias("_bronze_ingest_timestamp"),
    )


def transform_weather(df: DataFrame) -> DataFrame:
    """Clean weather observations and convert wind speed from knots to km/h."""
    cleaned = df.filter(F.col("_rescued_data").isNull()).select(
        F.trim(F.col("observation_id")).alias("observation_id"),
        F.upper(F.trim(F.col("airport_iata"))).alias("airport_iata"),
        F.to_timestamp(F.col("observed_at_utc")).alias("observed_at_utc"),
        F.col("temperature_c").cast("double").alias("temperature_c"),
        F.col("wind_speed_kts").cast("double").alias("wind_speed_kts"),
        F.col("visibility_km").cast("double").alias("visibility_km"),
        F.upper(F.trim(F.col("weather_condition"))).alias("weather_condition"),
        F.col("is_severe_weather").cast("boolean").alias("is_severe_weather"),
        F.col("_ingest_timestamp").alias("_bronze_ingest_timestamp"),
    )
    return cleaned.withColumn(
        "wind_speed_kmh",
        F.round(F.col("wind_speed_kts") * F.lit(KNOTS_TO_KMH), 1),
    )


def transform_cargo_manifests(df: DataFrame) -> DataFrame:
    """Standardize cargo manifests and derive route code and value density."""
    cleaned = df.filter(F.col("_rescued_data").isNull()).select(
        F.trim(F.col("manifest_id")).alias("manifest_id"),
        F.upper(F.trim(F.col("flight_callsign"))).alias("flight_callsign"),
        F.upper(F.trim(F.col("origin_iata"))).alias("origin_iata"),
        F.upper(F.trim(F.col("destination_iata"))).alias("destination_iata"),
        F.upper(F.trim(F.col("cargo_category"))).alias("cargo_category"),
        F.upper(F.trim(F.col("priority_level"))).alias("priority_level"),
        F.col("total_weight_kg").cast("double").alias("total_weight_kg"),
        F.col("declared_value_usd").cast("double").alias("declared_value_usd"),
        F.col("temp_controlled_required").cast("boolean").alias("temp_controlled_required"),
        F.lower(F.trim(F.col("shipper_email"))).alias("shipper_email"),
        F.trim(F.col("consignee_phone")).alias("consignee_phone"),
        F.to_timestamp(F.col("manifest_created_utc")).alias("manifest_created_utc"),
        F.col("_ingest_timestamp").alias("_bronze_ingest_timestamp"),
    )
    return (
        cleaned.withColumn(
            "route_code",
            F.concat_ws("-", F.col("origin_iata"), F.col("destination_iata")),
        )
        .withColumn(
            "value_per_kg_usd",
            F.when(
                F.col("total_weight_kg") > 0.0,
                F.round(F.col("declared_value_usd") / F.col("total_weight_kg"), 2),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn("manifest_date", F.to_date(F.col("manifest_created_utc")))
    )


def validate_cargo_dq(df: DataFrame) -> DataFrame:
    """Enforce pre-MERGE Pipeline DQ Gate rules for PII-masked cargo manifests."""
    violations = df.filter(
        (F.col("total_weight_kg").isNull())
        | (F.col("total_weight_kg") <= 0.0)
        | (F.col("declared_value_usd").isNotNull() & (F.col("declared_value_usd") < 0.0))
        | (F.col("origin_iata") == F.col("destination_iata"))
    ).count()

    if violations > 0:
        raise ValueError(
            f"Cargo manifest DQ gate failed: {violations} row(s) violated business rules."
        )
    return df
