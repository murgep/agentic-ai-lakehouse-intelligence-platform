"""
Centralized data quality rules for the Retail360 platform.

Each dataset contains a list of configurable validation rules.

Required properties:
    rule_name   : Unique rule identifier within a dataset.
    column      : Business column to validate.
    rule_type   : Validation operation supported by the framework.
    severity    : Determines how failed validation is handled.

Severity levels:
    ERROR   : Reject the record and route it to quarantine.
    WARNING : Retain the record with warning metadata unless
              another ERROR rule fails.

Additional properties depend on the configured rule type.
"""

DATA_QUALITY_RULES = {
    "customers": [
        {
            "rule_name": "customer_id_not_null",
            "column": "customer_id",
            "rule_type": "not_null",
            "severity": "ERROR"
        },
        {
            "rule_name": "customer_name_not_empty",
            "column": "customer_name",
            "rule_type": "not_empty",
            "severity": "ERROR"
        },
        {
            "rule_name": "customer_region_valid",
            "column": "region",
            "rule_type": "allowed_values",
            "allowed_values": ["North", "South", "East", "West"],
            "severity": "ERROR"
        },
        {
            "rule_name": "customer_name_max_length",
            "column": "customer_name",
            "rule_type": "max_length",
            "max_length": 50,
            "severity": "WARNING"
        },
        {
            "rule_name": "customer_segment_valid",
            "column": "customer_segment",
            "rule_type": "allowed_values",
            "allowed_values": ["Regular", "Premium", "VIP"],
            "severity": "ERROR"
        }
    ]
}