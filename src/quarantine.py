# Import PySpark DataFrame and column types
from pyspark.sql import DataFrame, Column

# Import PySpark functions for data transformations
from pyspark.sql import functions as F

# Import Window for assigning occurrence sequences
from pyspark.sql.window import Window

# Import Delta Lake API for quarantine persistence
from delta.tables import DeltaTable

# Import shared business column and audit metadata definitions
from src.deduplication import (
    get_business_columns,
    AUDIT_COLUMNS
)

def build_business_key(
    df: DataFrame,
    primary_keys: list[str]
) -> Column:
    """Generate a JSON representation of the business key."""

    # Ensure primary keys are configured
    if not primary_keys:
        raise ValueError("Primary keys must be configured")

    # Verify that all configured key columns exist
    missing_keys = set(primary_keys) - set(df.columns)

    if missing_keys:
        raise ValueError(f"Missing primary keys: {missing_keys}")

    # Convert single or composite keys into JSON
    # Preserve NULL values for rejected business records
    return F.to_json(
        F.struct(*[F.col(key) for key in primary_keys]),
        options={"ignoreNullFields": "false"}
    )

def build_record_payload(df: DataFrame) -> Column:
    """Convert rejected business data into a JSON payload."""

    # Reuse our existing business column identification logic
    # Sort columns to maintain consistent JSON field ordering
    business_columns = sorted(get_business_columns(df))

    # Convert business columns into JSON while preserving NULL values
    return F.to_json(
        F.struct(*[F.col(column) for column in business_columns]),
        options={"ignoreNullFields": "false"}
    )

def standardize_failure_metadata(
    df: DataFrame,
    failure_stage: str
) -> DataFrame:
    """Standardize failure metadata for rejected records."""

    # Preserve existing data quality failure metadata
    if failure_stage == "DATA_QUALITY":

        required_columns = {
            "_dq_status",
            "_dq_failure_reasons"
        }

        missing_columns = required_columns - set(df.columns)

        if missing_columns:
            raise ValueError(
                f"Missing DQ columns: {missing_columns}"
            )

    # Assign failure metadata to conflicting duplicate records
    elif failure_stage == "DEDUPLICATION":

        df = (
            df
            .withColumn("_dq_status", F.lit("FAIL"))
            .withColumn(
                "_dq_failure_reasons",
                F.array(F.lit("conflicting_duplicate_key"))
            )
        )

    else:
        raise ValueError(
            f"Unsupported failure stage: {failure_stage}"
        )

    # Create an empty warning array when warnings are unavailable
    if "_dq_warning_reasons" not in df.columns:
        df = df.withColumn(
            "_dq_warning_reasons",
            F.array().cast("array<string>")
        )

    # Identify the processing stage responsible for the rejection
    return df.withColumn(
        "failure_stage",
        F.lit(failure_stage)
    )

def build_quarantine_id() -> Column:
    """Generate a deterministic ID for a quarantined record."""

    # Combine stable source metadata and rejected business data
    identity = F.struct(
        F.col("source_table"),
        F.col("failure_stage"),
        F.col("_source_system"),
        F.col("_source_file"),
        F.col("_batch_id"),
        F.col("record_payload")
    )

    # Generate a deterministic SHA-256 hash
    return F.sha2(
        F.to_json(
            identity,
            options={"ignoreNullFields": "false"}
        ),
        256
    )


def assign_occurrence_ids(df: DataFrame) -> DataFrame:
    """
    Assign unique quarantine IDs to repeated occurrences
    while preserving the original ID for the first occurrence.
    """

    # Group records sharing the same original quarantine ID
    occurrence_window = (
        Window
        .partitionBy("quarantine_id")
        .orderBy(
            F.col("_ingestion_timestamp").asc_nulls_last(),
            F.col("_job_run_id").asc_nulls_last()
        )
    )

    # Assign a sequential number within each identity group
    df = df.withColumn(
        "_occurrence_number",
        F.row_number().over(occurrence_window)
    )

    # Generate a deterministic ID for additional occurrences
    occurrence_id = F.sha2(
        F.concat_ws(
            "|",
            F.col("quarantine_id"),
            F.col("_occurrence_number").cast("string")
        ),
        256
    )

    # Preserve the original ID for the first occurrence
    df = df.withColumn(
        "quarantine_id",
        F.when(
            F.col("_occurrence_number") == 1,
            F.col("quarantine_id")
        ).otherwise(occurrence_id)
    )

    # Remove the temporary column to preserve the existing schema
    return df.drop("_occurrence_number")


def prepare_quarantine_records(
    df: DataFrame,
    source_table: str,
    primary_keys: list[str],
    failure_stage: str
) -> DataFrame:
    """Prepare rejected records for quarantine storage."""

    # Validate that original audit metadata is available
    missing_columns = set(AUDIT_COLUMNS) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing audit columns: {missing_columns}"
        )

    # Generate payload and business key from the original input
    quarantine_df = (
        df
        .withColumn("record_payload", build_record_payload(df))
        .withColumn("business_key", build_business_key(df, primary_keys))
    )

    # Standardize failure and warning metadata
    quarantine_df = standardize_failure_metadata(
        quarantine_df,
        failure_stage
    )

    # Add quarantine-specific metadata
    quarantine_df = (
        quarantine_df
        .withColumn("source_table", F.lit(source_table))
        .withColumn("quarantine_id", build_quarantine_id())
        .withColumn("quarantine_timestamp", F.current_timestamp())
        .withColumn("quarantine_status", F.lit("PENDING"))
    )

    # Assign unique IDs to repeated physical occurrences
    quarantine_df = assign_occurrence_ids(quarantine_df)
    
    # Return only the standardized quarantine schema
    return quarantine_df.select(
        "quarantine_id",
        "source_table",
        "business_key",
        "failure_stage",
        "_dq_status",
        "_dq_failure_reasons",
        "_dq_warning_reasons",
        "record_payload",
        "quarantine_timestamp",
        "quarantine_status",
        *AUDIT_COLUMNS
    )

def write_quarantine_records(
    df: DataFrame,
    target_table: str
) -> None:
    """Insert new quarantine records without modifying existing records."""

    # Access the existing target Delta table
    target = DeltaTable.forName(
        df.sparkSession,
        target_table
    )

    # Insert only previously unseen quarantine records
    (
        target.alias("target")
        .merge(
            df.alias("source"),
            "target.quarantine_id = source.quarantine_id"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )