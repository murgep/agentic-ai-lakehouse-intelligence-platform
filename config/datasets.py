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