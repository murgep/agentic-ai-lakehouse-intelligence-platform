from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from decimal import Decimal
from pyspark.sql import SparkSession

def calculate_metrics(
    df: DataFrame,
    dataset_config: dict
) -> dict:

    primary_key = dataset_config["primary_key"]

    expressions = [
        F.count("*").alias("record_count"),

        F.countDistinct(primary_key).alias("distinct_keys"),

        F.count(
            F.when(F.col(primary_key).isNull(), 1)
        ).alias("null_keys")
    ]

    # Numeric reconciliation metrics
    for column_name in dataset_config["sum_columns"]:

        expressions.append(
            F.sum(column_name).alias(f"sum_{column_name}")
        )

    # Date reconciliation metrics
    date_column = dataset_config["date_column"]

    if date_column:

        expressions.extend([
            F.min(date_column).alias("min_date"),
            F.max(date_column).alias("max_date")
        ])

    return df.agg(*expressions).first().asDict()


def normalize_metric(metric_name: str, value):

    if value is None:
        return None

    if metric_name in ["min_date", "max_date"]:
        return str(value)

    return Decimal(str(value))


def compare_metrics(
    source_metrics: dict,
    target_metrics: dict
) -> list:

    results = []

    metric_names = sorted(
        set(source_metrics) | set(target_metrics)
    )

    for metric_name in metric_names:

        source_value = normalize_metric(
            metric_name,
            source_metrics.get(metric_name)
        )

        target_value = normalize_metric(
            metric_name,
            target_metrics.get(metric_name)
        )

        difference = None

        if (
            metric_name not in source_metrics
            or metric_name not in target_metrics
        ):
            status = "FAIL"
            reason = "MISSING_METRIC"

        elif source_value == target_value:
            status = "PASS"
            reason = "MATCH"

        else:
            status = "FAIL"
            reason = "VALUE_MISMATCH"

        if (
            isinstance(source_value, Decimal)
            and isinstance(target_value, Decimal)
        ):
            difference = target_value - source_value

        results.append({
            "metric_name": metric_name,
            "source_value": str(source_value)
                if source_value is not None else None,
            "target_value": str(target_value)
                if target_value is not None else None,
            "difference": str(difference)
                if difference is not None else None,
            "status": status,
            "reason": reason
        })

    return results

def load_baseline(
    spark: SparkSession,
    baseline_table: str,
    layer: str = "source"
) -> dict:

    # Read baseline metrics for the requested layer
    baseline_df = (
        spark.table(baseline_table)
        .filter(F.col("layer") == layer)
    )

    # Store metrics grouped by dataset name
    baseline = {}

    # Collect only the small aggregated metric dataset
    for row in baseline_df.collect():

        table_name = row["table_name"]
        metric_name = row["metric_name"]
        metric_value = row["metric_value"]

        # Create a dictionary for each dataset
        if table_name not in baseline:
            baseline[table_name] = {}

        # Prevent duplicate baseline metrics
        if metric_name in baseline[table_name]:
            raise ValueError(
                f"Duplicate baseline metric: "
                f"{table_name}.{metric_name}"
            )

        # Store the metric value
        baseline[table_name][metric_name] = metric_value

    return baseline