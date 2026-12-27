"""
Centralized data cleansing configuration for Retail360.

CLEANSING_CONFIG:
    Defines column-level cleansing operations.
    Operations are executed in the configured sequence.

VALUE_MAPPING_CONFIG:
    Maps source values to standardized business values.
    Source keys must be lowercase because the framework
    normalizes input values before comparison.
"""

# Dataset-specific cleansing operations
CLEANSING_CONFIG = {
    "customers": {
        "customer_name": ["trim", "empty_to_null"],
        "region": ["trim", "initcap", "empty_to_null"],
        "customer_segment": ["trim", "empty_to_null"]
    }
}


# Dataset-specific business value mappings
VALUE_MAPPING_CONFIG = {
    "customers": {
        "customer_segment": {
            "regular": "Regular",
            "premium": "Premium",
            "vip": "VIP"
        }
    }
}