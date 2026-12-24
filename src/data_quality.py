from pyspark.sql import functions as F
from pyspark.sql import Column
from pyspark.sql import DataFrame

def build_validation_condition(rule: dict) -> Column:

    # Retrieve the column and rule type from configuration
    column = F.col(rule["column"])
    rule_type = rule["rule_type"]

    # Rule 1: Column must not contain NULL values
    if rule_type == "not_null":
        return column.isNotNull()

    # Rule 2: Column must not be NULL, empty or whitespace-only
    elif rule_type == "not_empty":
        return column.isNotNull() & (F.trim(column) != "")

    # Rule 3: Column must contain an approved business value
    elif rule_type == "allowed_values":
        return column.isNotNull() & column.isin(
            rule["allowed_values"]
        )

    # Rule 4: Text length must not exceed the configured limit
    elif rule_type == "max_length":
        return column.isNotNull() & (
            F.length(column) <= rule["max_length"]
        )
    # Raise an error if the configured rule type is unsupported
    else:
        raise ValueError(f"Unsupported rule type: {rule_type}")



def validate_records(df: DataFrame, rules: list) -> DataFrame:

    # Validate rule configuration before processing records
    validate_rule_config(df, rules)


    # Maintain separate lists for errors and warnings
    error_conditions = []
    warning_conditions = []

    # Process each configured data quality rule
    for rule in rules:

        # Build the validation condition
        condition = build_validation_condition(rule)

        # Treat FALSE or NULL validation results as failures
        failure_condition = F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(rule["rule_name"])
        )

        # Separate failures based on rule severity
        if rule["severity"] == "ERROR":
            error_conditions.append(failure_condition)

        elif rule["severity"] == "WARNING":
            warning_conditions.append(failure_condition)

        else:
            raise ValueError(
                f"Unsupported severity: {rule['severity']}"
            )

    # Create an array containing failed ERROR rules
    df = df.withColumn(
        "_dq_failure_reasons",
        F.array(*error_conditions).cast("array<string>")
    )

    # Create an array containing failed WARNING rules
    df = df.withColumn(
        "_dq_warning_reasons",
        F.array(*warning_conditions).cast("array<string>")
    )

    # Remove NULL elements representing successful rules
    df = df.withColumn(
        "_dq_failure_reasons",
        F.filter(
            F.col("_dq_failure_reasons"),
            lambda reason: reason.isNotNull()
        )
    )

    df = df.withColumn(
        "_dq_warning_reasons",
        F.filter(
            F.col("_dq_warning_reasons"),
            lambda reason: reason.isNotNull()
        )
    )

    # Determine the final status, giving errors priority
    df = df.withColumn(
        "_dq_status",
        F.when(
            F.size("_dq_failure_reasons") > 0,
            F.lit("FAIL")
        ).when(
            F.size("_dq_warning_reasons") > 0,
            F.lit("WARNING")
        ).otherwise(F.lit("PASS"))
    )

    return df


def calculate_quality_metrics(
    df: DataFrame,
    rules: list,
    table_name: str
) -> list:
    # Validate rule configuration before calculating metrics
    validate_rule_config(df, rules)
    # Start with the total record count expression
    expressions = [
        F.count("*").alias("total_records")
    ]

    # Build a failure count expression for each rule
    for rule in rules:

        condition = build_validation_condition(rule)

        # Treat FALSE and NULL validation results as failures
        failed_condition = ~F.coalesce(
            condition,
            F.lit(False)
        )

        # Count records that failed the configured rule
        expressions.append(
            F.count(
                F.when(failed_condition, 1)
            ).alias(rule["rule_name"])
        )

    # Calculate all metrics using a single Spark aggregation
    metrics = df.agg(*expressions).first().asDict()

    # Retrieve the total number of input records
    total_records = metrics["total_records"]

    # Create a list to store formatted quality results
    results = []

    for rule in rules:

        # Retrieve the failed record count for this rule
        failed_records = metrics[rule["rule_name"]]

        # Calculate passed records
        passed_records = total_records - failed_records

        # Store the data quality result
        results.append({
            "table_name": table_name,
            "rule_name": rule["rule_name"],
            "column_name": rule["column"],
            "severity": rule["severity"],
            "total_records": total_records,
            "passed_records": passed_records,
            "failed_records": failed_records,
            "status": "PASS" if failed_records == 0 else "FAIL"
        })

    return results

def separate_records(df: DataFrame) -> tuple[DataFrame, DataFrame]:

    # PASS and WARNING records are eligible for Silver
    valid_df = df.filter(
        F.col("_dq_status").isin("PASS", "WARNING")
    )

    # FAIL records must be sent to quarantine
    invalid_df = df.filter(
        F.col("_dq_status") == "FAIL"
    )

    # Return both DataFrames
    return valid_df, invalid_df

def validate_rule_config(df: DataFrame, rules: list) -> None:

    # Ensure at least one rule is configured
    if not rules:
        raise ValueError("No data quality rules configured")

    # Define mandatory configuration properties
    required_fields = {
        "rule_name",
        "column",
        "rule_type",
        "severity"
    }

    # Define currently supported rule types
    supported_types = {
        "not_null",
        "not_empty",
        "allowed_values",
        "max_length"
    }

    # Track rule names to detect duplicate configurations
    rule_names = set()

    for rule in rules:

        # Check whether mandatory properties are missing
        missing_fields = required_fields - set(rule)

        if missing_fields:
            raise ValueError(
                f"Missing rule properties: {missing_fields}"
            )

        rule_name = rule["rule_name"]

        # Check for duplicate rule names
        if rule_name in rule_names:
            raise ValueError(f"Duplicate rule name: {rule_name}")

        rule_names.add(rule_name)

        # Check whether the configured column exists
        if rule["column"] not in df.columns:
            raise ValueError(
                f"Column does not exist: {rule['column']}"
            )

        # Check whether the rule type is supported
        if rule["rule_type"] not in supported_types:
            raise ValueError(
                f"Unsupported rule type: {rule['rule_type']}"
            )

        # Validate the configured severity
        if rule["severity"] not in ["ERROR", "WARNING"]:
            raise ValueError(
                f"Invalid severity: {rule['severity']}"
            )

        # Validate allowed values configuration
        if rule["rule_type"] == "allowed_values":
            if not rule.get("allowed_values"):
                raise ValueError(
                    f"Missing allowed values: {rule_name}"
                )

        # Validate maximum length configuration
        if rule["rule_type"] == "max_length":
            max_length = rule.get("max_length")

            if type(max_length) is not int or max_length <= 0:
                raise ValueError(
                    f"Invalid maximum length: {rule_name}"
                )