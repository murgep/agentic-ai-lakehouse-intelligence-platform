"""
Centralized dataset configuration for the Retail360 platform.

Used by ingestion, reconciliation and Silver processing frameworks.

Configuration properties:
    primary_key : Column identifying a business record.
    sum_columns : Numeric columns used for reconciliation totals.
    date_column : Date column used for minimum and maximum date checks.

Use an empty list when numeric reconciliation is not required.
Use None when date reconciliation is not required.
"""

DATASET_CONFIG = {
    "customers": {
        "primary_key": "customer_id",
        "sum_columns": [],
        "date_column": "registration_date"
    },
    "products": {
        "primary_key": "product_id",
        "sum_columns": ["unit_price", "cost_price"],
        "date_column": None
    },
    "orders": {
        "primary_key": "order_id",
        "sum_columns": [],
        "date_column": "order_date"
    },
    "order_items": {
        "primary_key": "order_item_id",
        "sum_columns": [
            "quantity",
            "gross_amount",
            "discount_amount",
            "net_amount",
            "total_cost",
            "gross_profit"
        ],
        "date_column": None
    },
    "inventory": {
        "primary_key": "inventory_id",
        "sum_columns": ["stock_quantity"],
        "date_column": "snapshot_date"
    },
    "returns": {
        "primary_key": "return_id",
        "sum_columns": [
            "return_quantity",
            "refund_amount"
        ],
        "date_column": "return_date"
    }
}

def normalize_primary_keys(
    primary_keys,
    dataset_name: str = "dataset"
) -> list[str]:
    """Validate primary key configuration and return a list."""

    # Convert a single primary key into a list
    if isinstance(primary_keys, str):
        primary_keys = [primary_keys]

    # Ensure at least one primary key is configured
    if not isinstance(primary_keys, list) or not primary_keys:
        raise ValueError(
            f"Invalid primary key configuration for {dataset_name}"
        )

    # Reject invalid or empty column names
    for key in primary_keys:
        if not isinstance(key, str) or not key.strip():
            raise ValueError(
                f"Invalid primary key column for {dataset_name}"
            )

    # Remove accidental leading and trailing spaces
    primary_keys = [key.strip() for key in primary_keys]

    # Prevent repeated primary key columns
    if len(primary_keys) != len(set(primary_keys)):
        raise ValueError(
            f"Duplicate primary key columns for {dataset_name}"
        )

    return primary_keys


def get_primary_keys(dataset_name: str) -> list[str]:
    """Retrieve validated primary keys for a registered dataset."""

    # Verify that the dataset is registered
    if dataset_name not in DATASET_CONFIG:
        raise ValueError(f"Unknown dataset: {dataset_name}")

    # Retrieve the configured primary key
    primary_keys = DATASET_CONFIG[dataset_name].get("primary_key")

    # Reuse centralized primary key validation
    return normalize_primary_keys(primary_keys, dataset_name)