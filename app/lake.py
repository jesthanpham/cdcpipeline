"""Where the Iceberg tables live. The consumer, the tests and the benchmark all use this."""
import os

from pyiceberg.catalog.sql import SqlCatalog

NAMESPACE = "changelog"


def open_catalog(**extra) -> SqlCatalog:
    # Spark opens the same catalog over JDBC, so the name "lake" must match on both sides.
    return SqlCatalog(
        "lake",
        uri=os.environ.get("CATALOG_URI", "postgresql+psycopg2://app:app@postgres/iceberg"),
        warehouse=os.environ.get("WAREHOUSE", "file:///warehouse"),
        **extra,
    )
