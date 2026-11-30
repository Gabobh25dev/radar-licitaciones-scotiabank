"""Bronze → silver del OCDS: selección de columnas, tipos, RUC, duplicados, reglas de calidad y seudonimización.

Uso: spark-submit --master yarn src/batch/bronze_a_silver_ocds.py
Salida: silver/ocds (Parquet Snappy, partición anio y departamento) y silver/rechazados/ocds.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.batch import columnas_ocds as col  # noqa: E402
from src.calidad.reglas import (aplicar_reglas, completitud, guardar_resumen, id_proveedor,  # noqa: E402
                                nombre_publicable, reglas_adjudicacion, resumen_reglas)
from src.calidad.ruc import obtener_sal  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def leer_bronze(spark):
    return (spark.read.options(**col.LECTURA_OCDS)
            .option("recursiveFileLookup", "true").csv(rutas.ruta("ocds_crudo")))


def transformar(crudo, sal: str):
    m = {**col.OCDS, **col.opcionales_disponibles()}
    sel = crudo.select(*[F.col(f"`{origen}`").alias(destino) for destino, origen in m.items()])
    df = (sel
          .withColumn("ruc", F.nullif(F.regexp_extract("ruc_proveedor", r"(\d{11})", 1), F.lit("")))
          .withColumn("monto", F.regexp_replace("monto", ",", "").cast("decimal(18,2)"))
          .withColumn("moneda", F.upper(F.trim("moneda")))
          .withColumn("fecha_buena_pro", F.to_date(F.substring("fecha_buena_pro", 1, 10)))  # OCDS usa ISO 8601
          .withColumn("anio", F.year("fecha_buena_pro"))
          .withColumn("departamento", F.upper(F.trim("departamento")))
          .withColumn("entidad", F.upper(F.trim("entidad")))
          .withColumn("descripcion", F.trim(F.regexp_replace("descripcion", r"\s+", " ")))
          .withColumn("categoria", F.lower(F.trim("categoria")))
          .withColumn("clasificacion", F.trim("clasificacion")))
    if "fecha_contrato" in df.columns:
        df = df.withColumn("fecha_contrato", F.to_date(F.substring("fecha_contrato", 1, 10)))
    df = df.dropDuplicates(["ocid", "item", "ruc"])
    aceptados, rechazados = aplicar_reglas(df, reglas_adjudicacion())

    def publicar(d):
        return (d.withColumn("es_persona_natural", F.col("ruc").startswith("10"))
                 .withColumn("id_proveedor", id_proveedor("ruc", sal))
                 .withColumn("nombre_proveedor", nombre_publicable("nombre_proveedor", "ruc"))
                 .drop("ruc", "ruc_proveedor"))
    return df, publicar(aceptados), publicar(rechazados)


def main(spark=None):
    propia = spark is None
    spark = spark or crear_spark("bronze_a_silver_ocds")
    col.verificar()
    with corrida_batch("bronze_a_silver_ocds") as c:
        crudo = leer_bronze(spark)
        df, aceptados, rechazados = transformar(crudo, obtener_sal())
        total = df.count()
        c.entrada = crudo.count()
        (aceptados.write.mode("overwrite").partitionBy("anio", "departamento")
         .parquet(rutas.ruta("ocds")))
        rechazados.write.mode("overwrite").parquet(rutas.ruta("rechazados", "ocds"))
        c.salida = spark.read.parquet(rutas.ruta("ocds")).count()
        c.detalle = f"duplicados={c.entrada - total}; rechazados={total - c.salida}"
        guardar_resumen(resumen_reglas(total, spark.read.parquet(rutas.ruta("rechazados", "ocds")), "ocds")
                        + completitud(df, ["ruc", "monto", "fecha_buena_pro", "clasificacion", "departamento"], "ocds"))
    if propia:
        spark.stop()


if __name__ == "__main__":
    main()
