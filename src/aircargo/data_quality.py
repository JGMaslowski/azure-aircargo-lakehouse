from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def split_cargo_quarantine(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Split cargo manifests into valid Silver records and quarantined records.

    Quarantined rows include:
    - dq_error_reason: semicolon-separated list of all violated DQ rules
    - _quarantined_at_utc: UTC timestamp when the record was quarantined
    """
    dq_reasons = F.array(
        F.when(
            F.col("manifest_id").isNull() | (F.trim(F.col("manifest_id")) == ""),
            F.lit("MISSING_MANIFEST_ID"),
        ),
        F.when(
            F.col("total_weight_kg").isNull() | (F.col("total_weight_kg") <= 0.0),
            F.lit("INVALID_WEIGHT"),
        ),
        F.when(
            F.col("declared_value_usd").isNotNull() & (F.col("declared_value_usd") < 0.0),
            F.lit("NEGATIVE_DECLARED_VALUE"),
        ),
        F.when(
            F.col("origin_iata") == F.col("destination_iata"),
            F.lit("SAME_ORIGIN_DESTINATION"),
        ),
    )

    evaluated = df.withColumn("dq_error_reason", F.concat_ws("; ", dq_reasons))

    valid_df = evaluated.filter(F.col("dq_error_reason") == "").drop("dq_error_reason")
    quarantine_df = evaluated.filter(F.col("dq_error_reason") != "").withColumn(
        "_quarantined_at_utc", F.current_timestamp()
    )

    return valid_df, quarantine_df
