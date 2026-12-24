# Define dataset-specific cleansing operations
CLEANSING_CONFIG = {

    "customers": {

        # Remove unnecessary spaces and standardize missing names
        "customer_name": [
            "trim",
            "empty_to_null"
        ],

        # Standardize region formatting
        "region": [
            "trim",
            "initcap",
            "empty_to_null"
        ],

        # Standardize customer segment formatting
        "customer_segment": [
            "trim",
            "empty_to_null"
        ]
    }
}

# Define standard business values for each dataset
VALUE_MAPPING_CONFIG = {

    "customers": {

        # Map different representations to standard segments
        "customer_segment": {
            "regular": "Regular",
            "premium": "Premium",
            "vip": "VIP"
        }
    }
}