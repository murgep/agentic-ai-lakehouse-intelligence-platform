from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def read_source(
    spark: SparkSession,
    source_path: str,
    table_name: str
) -> DataFrame:

    return spark.read.parquet(
        f"{source_path}/{table_name}"
    )


def add_audit_columns(
    df: DataFrame,
    source_system: str,
    batch_id: str,
    job_run_id: str
) -> DataFrame:

    # Add ingestion timestamp
    df = df.withColumn(
        "_ingestion_timestamp", F.current_timestamp()
    )

    # Add source system name
    df = df.withColumn(
        "_source_system", F.lit(source_system)
    )

    # Add ingestion batch ID
    df = df.withColumn(
        "_batch_id", F.lit(batch_id)
    )

    # Add original source file path
    df = df.withColumn(
        "_source_file", F.col("_metadata.file_path")
    )

    # Add Databricks Job run ID
    df = df.withColumn(
        "_job_run_id", F.lit(job_run_id)
    )

    return df

def write_bronze(
    df: DataFrame,
    target_table: str,
    mode: str = "overwrite"
) -> None:

    # Write data into the Bronze Delta table
    df.write.format("delta") \
        .mode(mode) \
        .option("mergeSchema", "true") \
        .saveAsTable(target_table)