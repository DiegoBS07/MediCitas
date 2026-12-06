"""Time zones of the clinics already published in ``dim_clinic`` (step 5.3; rule R10, D03.5).

An appointment's clinic is looked up first among the clinics of its own batch and then here. Before
the first publication (Etapa 7) the table does not exist and the directory is empty. Inferred
clinics (D04.8) have no real time zone and are never used.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CLINIC_TIMEZONE_SCHEMA = StructType([
    StructField("tenant_id", StringType(), True),
    StructField("timezone", StringType(), True),
])


class PublishedClinicDirectory:
    def __init__(self, spark: SparkSession, warehouse_database: str) -> None:
        self._spark = spark
        self._table = f"{warehouse_database}.dim_clinic"

    def timezones(self) -> DataFrame:
        """``(tenant_id, timezone)`` of every published, non-inferred clinic."""
        if not self._spark.catalog.tableExists(self._table):
            return self._spark.createDataFrame([], CLINIC_TIMEZONE_SCHEMA)
        return (self._spark.table(self._table)
                .where(~F.col("is_inferred") & F.col("timezone").isNotNull())
                .select("tenant_id", "timezone"))
