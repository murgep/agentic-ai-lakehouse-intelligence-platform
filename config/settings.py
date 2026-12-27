# Project configuration
PROJECT_NAME = "Retail360"


# Unity Catalog configuration
CATALOG_NAME = "retail360"


# Schema names
SOURCE_SCHEMA = "source"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
OPERATIONS_SCHEMA = "operations"


# Fully qualified schema names
SOURCE = f"{CATALOG_NAME}.{SOURCE_SCHEMA}"
BRONZE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"
SILVER = f"{CATALOG_NAME}.{SILVER_SCHEMA}"
GOLD = f"{CATALOG_NAME}.{GOLD_SCHEMA}"
OPERATIONS = f"{CATALOG_NAME}.{OPERATIONS_SCHEMA}"


# Source volume configuration
SOURCE_VOLUME = "retail_source"

SOURCE_PATH = (
    f"/Volumes/{CATALOG_NAME}/{SOURCE_SCHEMA}/{SOURCE_VOLUME}"
)


# Operational Delta tables
RECONCILIATION_BASELINE_TABLE = (
    f"{OPERATIONS}.reconciliation_baseline"
)

RECONCILIATION_RESULTS_TABLE = (
    f"{OPERATIONS}.reconciliation_results"
)

QUARANTINE_TABLE = f"{OPERATIONS}.quarantine_records"