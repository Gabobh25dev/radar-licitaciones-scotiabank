"""Creación de la sesión de Spark con la misma configuración en la VM y en GitHub Actions."""
from __future__ import annotations

import os


def crear_spark(nombre: str, paquetes: list[str] | None = None):
    from pyspark.sql import SparkSession

    b = (SparkSession.builder.appName(f"radar-{nombre}")
         .config("spark.sql.session.timeZone", "America/Lima")
         .config("spark.sql.parquet.compression.codec", "snappy")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic"))
    # En la VM el master lo define spark-submit (--master yarn); en Actions y en pruebas, local.
    if os.environ.get("RADAR_PERFIL", "local") == "local" and not os.environ.get("SPARK_MASTER"):
        b = b.master("local[*]")
    if paquetes:
        b = b.config("spark.jars.packages", ",".join(paquetes))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
