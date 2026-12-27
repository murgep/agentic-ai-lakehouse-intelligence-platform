# Project configuration

PROJECT_NAME = "Retail360"

# Unity Catalog configuration
CATALOG_NAME = "retail360"

BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
OPERATIONS_SCHEMA = "operations"

# Fully qualified schema names
BRONZE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"
SILVER = f"{CATALOG_NAME}.{SILVER_SCHEMA}"
GOLD = f"{CATALOG_NAME}.{GOLD_SCHEMA}"
OPERATIONS = f"{CATALOG_NAME}.{OPERATIONS_SCHEMA}"


# Source system configuration
SOURCE_SCHEMA = "source"
SOURCE = f"{CATALOG_NAME}.{SOURCE_SCHEMA}"

SOURCE_VOLUME = "retail_source"

SOURCE_PATH = (
    f"/Volumes/{CATALOG_NAME}/{SOURCE_SCHEMA}/{SOURCE_VOLUME}"
)

# Operational tables
RECONCILIATION_BASELINE_TABLE = (
    f"{OPERATIONS}.reconciliation_baseline"
)

# Stores historical reconciliation results
RECONCILIATION_RESULTS_TABLE = (
    f"{OPERATIONS}.reconciliation_results"
)

# Fully qualified operations schema
OPERATIONS = f"{CATALOG_NAME}.{OPERATIONS_SCHEMA}"

# Centralized quarantine table
QUARANTINE_TABLE = f"{OPERATIONS}.quarantine_records"