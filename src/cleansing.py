from pyspark.sql import functions as F
from pyspark.sql import Column, DataFrame


def apply_cleansing_operation(
    column: Column,
    operation: str
) -> Column:

    # Remove leading and trailing spaces
    if operation == "trim":
        return F.trim(column)

    # Convert text to title case
    elif operation == "initcap":
        return F.initcap(column)

    # Convert text to uppercase
    elif operation == "upper":
        return F.upper(column)

    # Convert text to lowercase
    elif operation == "lower":
        return F.lower(column)

    # Standardize empty strings to NULL
    elif operation == "empty_to_null":
        return F.when(
            column == "",
            F.lit(None).cast("string")
        ).otherwise(column)

    # Reject unsupported cleansing operations
    else:
        raise ValueError(
            f"Unsupported cleansing operation: {operation}"
        )

    
def cleanse_records(
    df: DataFrame,
    cleansing_config: dict
) -> DataFrame:

    # Process each configured column
    for column_name, operations in cleansing_config.items():

        # Verify that the configured column exists
        if column_name not in df.columns:
            raise ValueError(
                f"Column does not exist: {column_name}"
            )

        # Start with the original column
        column = F.col(column_name)

        # Apply cleansing operations in the configured order
        for operation in operations:
            column = apply_cleansing_operation(
                column,
                operation
            )

        # Replace the original column with the cleansed column
        df = df.withColumn(column_name, column)

    # Return the cleansed DataFrame
    return df

def standardize_business_values(
    df: DataFrame,
    mapping_config: dict
) -> DataFrame:

    # Process each column configured for value mapping
    for column_name, value_mapping in mapping_config.items():

        # Verify that the configured column exists
        if column_name not in df.columns:
            raise ValueError(
                f"Column does not exist: {column_name}"
            )

        # Preserve the original value by default
        standardized_column = F.col(column_name)

        # Apply each configured business value mapping
        for source_value, target_value in value_mapping.items():

            standardized_column = F.when(
                F.lower(F.trim(F.col(column_name))) == source_value,
                F.lit(target_value)
            ).otherwise(standardized_column)

        # Replace the column with its standardized values
        df = df.withColumn(
            column_name,
            standardized_column
        )

    return df

def apply_cleansing(
    df: DataFrame,
    cleansing_config: dict,
    mapping_config: dict
) -> DataFrame:

    # Apply generic cleansing operations
    df = cleanse_records(
        df,
        cleansing_config
    )

    # Standardize business-specific values
    df = standardize_business_values(
        df,
        mapping_config
    )

    # Return the final cleansed DataFrame
    return df