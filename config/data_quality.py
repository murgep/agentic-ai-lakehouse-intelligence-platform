# Define data quality rules for each dataset
DATA_QUALITY_RULES = {
    "customers": [
        {
            # Customer ID is a mandatory field
            "rule_name": "customer_id_not_null",
            "column": "customer_id",
            "rule_type": "not_null",
            "severity": "ERROR"
        },
        {
            # Customer name must not be null or empty
            "rule_name": "customer_name_not_empty",
            "column": "customer_name",
            "rule_type": "not_empty",
            "severity": "ERROR"
        },
        {
            # Region must contain an approved business value
            "rule_name": "customer_region_valid",
            "column": "region",
            "rule_type": "allowed_values",
            "allowed_values": ["North", "South", "East", "West"],
            "severity": "ERROR"
        },
        {
            # Customer names should not exceed 50 characters
            "rule_name": "customer_name_max_length",
            "column": "customer_name",
            "rule_type": "max_length",
            "max_length": 50,
            "severity": "WARNING"
        },
        # Validate customer segment against accepted business values
        {
            "rule_name": "customer_segment_valid",
            "column": "customer_segment",
            "rule_type": "allowed_values",
            "allowed_values": ["Regular", "Premium", "VIP"],
            "severity": "ERROR"
        }
    ]
}