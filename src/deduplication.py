from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Import shared metadata definitions and business column utility
from src.metadata import (
    AUDIT_COLUMNS,
    get_business_columns
)

def remove_identical_duplicates(
    df: DataFrame
) -> tuple[DataFrame, DataFrame]:

    # Identify columns representing business information
    business_columns = get_business_columns(df)

    # Ensure business columns are available
    if not business_columns:
        raise ValueError("No business columns found")

    # Verify that required audit columns exist
    missing_columns = set(AUDIT_COLUMNS) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing audit columns: {missing_columns}"
        )

    # Group identical business records and prioritize latest ingestion
    dedup_window = Window.partitionBy(
        *business_columns
    ).orderBy(
        F.col("_ingestion_timestamp").desc_nulls_last(),
        F.col("_batch_id").desc_nulls_last(),
        F.col("_job_run_id").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
        F.col("_source_system").desc_nulls_last()
    )

    # Assign a rank within each group of identical records
    ranked_df = df.withColumn(
        "_row_number",
        F.row_number().over(dedup_window)
    )

    # Retain one version of each business record
    retained_df = ranked_df.filter(
        F.col("_row_number") == 1
    ).drop("_row_number")

    # Capture excess records for duplicate auditing
    removed_df = ranked_df.filter(
        F.col("_row_number") > 1
    ).drop("_row_number")

    # Return both processing outcomes
    return retained_df, removed_df


def separate_conflicting_records(
    df: DataFrame,
    primary_keys: list
) -> tuple[DataFrame, DataFrame]:

    # Ensure primary keys are configured
    if not primary_keys:
        raise ValueError("Primary keys are required")

    # Verify that primary key columns exist
    missing_keys = set(primary_keys) - set(df.columns)

    if missing_keys:
        raise ValueError(
            f"Missing primary keys: {missing_keys}"
        )

    # Identify keys having multiple business versions
    conflicting_keys_df = (
        df.groupBy(*primary_keys)
        .count()
        .filter(F.col("count") > 1)
        .select(*primary_keys)
    )

    # Extract records belonging to conflicting keys
    conflicting_df = df.join(
        conflicting_keys_df,
        on=primary_keys,
        how="left_semi"
    )

    # Retain records without conflicting keys
    valid_df = df.join(
        conflicting_keys_df,
        on=primary_keys,
        how="left_anti"
    )

    # Return valid and conflicting records separately
    return valid_df, conflicting_df

def deduplicate_records(
    df: DataFrame,
    primary_keys: list
) -> tuple[DataFrame, DataFrame, DataFrame]:

    # Validate primary key configuration
    if not primary_keys:
        raise ValueError("Primary keys are required")

    missing_keys = set(primary_keys) - set(df.columns)

    if missing_keys:
        raise ValueError(
            f"Missing primary keys: {missing_keys}"
        )

    # Ensure null primary keys were rejected during validation
    for key in primary_keys:
        if df.filter(F.col(key).isNull()).limit(1).count() > 0:
            raise ValueError(f"Null primary key detected: {key}")

    # Remove exact and technical duplicates
    retained_df, removed_df = remove_identical_duplicates(df)

    # Separate unresolved conflicting business records
    valid_df, conflicting_df = separate_conflicting_records(
        retained_df,
        primary_keys
    )

    # Return all three processing outcomes
    return valid_df, conflicting_df, removed_df


def calculate_deduplication_metrics(
    input_df: DataFrame,
    valid_df: DataFrame,
    conflicting_df: DataFrame,
    removed_df: DataFrame,
    primary_keys: list,
    table_name: str
) -> dict:

    # Calculate record counts for each outcome
    input_count = input_df.count()
    valid_count = valid_df.count()
    conflicting_count = conflicting_df.count()
    removed_count = removed_df.count()

    # Count distinct conflicting business keys
    conflicting_key_count = (
        conflicting_df
        .select(*primary_keys)
        .distinct()
        .count()
    )

    # Calculate percentage of identical duplicates removed
    duplicate_percentage = (
        round(removed_count / input_count * 100, 2)
        if input_count > 0 else 0.0
    )

    # Verify that all input records are accounted for
    reconciled = input_count == (
        valid_count + conflicting_count + removed_count
    )

    # Return operational metrics
    return {
        "table_name": table_name,
        "input_records": input_count,
        "valid_records": valid_count,
        "conflicting_records": conflicting_count,
        "conflicting_keys": conflicting_key_count,
        "removed_duplicates": removed_count,
        "duplicate_percentage": duplicate_percentage,
        "reconciliation_status": "PASS" if reconciled else "FAIL"
    }