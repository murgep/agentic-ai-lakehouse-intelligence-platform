from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def find_missing_records(
    source_df: DataFrame,
    target_df: DataFrame,
    primary_key: str
) -> DataFrame:

    # Return source records that are missing from the target
    return source_df.join(
        target_df.select(primary_key),
        on=primary_key,
        how="left_anti"
    )


def find_unexpected_records(
    source_df: DataFrame,
    target_df: DataFrame,
    primary_key: str
) -> DataFrame:

    # Return target records that do not exist in the source
    return target_df.join(
        source_df.select(primary_key),
        on=primary_key,
        how="left_anti"
    )


def calculate_financial_impact(
    missing_df: DataFrame
) -> DataFrame:

    # Calculate the business impact of missing order items
    return missing_df.agg(
        F.count("*").alias("missing_records"),
        F.countDistinct("order_id").alias("affected_orders"),
        F.sum("quantity").alias("missing_quantity"),
        F.sum("gross_amount").alias("missing_gross_amount"),
        F.sum("discount_amount").alias("missing_discount"),
        F.sum("net_amount").alias("missing_net_amount"),
        F.sum("total_cost").alias("missing_cost"),
        F.sum("gross_profit").alias("missing_profit")
    )