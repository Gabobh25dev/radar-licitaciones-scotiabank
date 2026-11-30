"""Bronze → silver del OCDS (JSON Lines): aplanado a adjudicación × proveedor, periodo, tipos, RUC, duplicados, reglas de calidad y seudonimización.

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
    """JSON Lines con gzip, una línea por proceso; se lee con el esquema mínimo de columnas_ocds."""
    return (spark.read.schema(col.esquema_ocds()).option("recursiveFileLookup", "true")
            .json(rutas.ruta("ocds_crudo")))


def aplanar(crudo):
    """Proceso → una fila por adjudicación y proveedor, con las columnas lógicas de columnas_ocds.OCDS."""
    depto_buyer = F.filter("parties", lambda p: F.array_contains(p["roles"], "buyer"))
    por_award = crudo.select(
        "ocid", F.col("tender.title").alias("nomenclatura"), F.col("buyer.name").alias("entidad"),
        F.col("tender.mainProcurementCategory").alias("categoria"),
        F.element_at(depto_buyer, 1)["address"]["department"].alias("departamento"),
        F.explode("awards").alias("a"))
    item0 = F.element_at("a.items", 1)
    unspsc = F.element_at(F.filter(item0["additionalClassifications"], lambda c: c["scheme"] == "UNSPSC"), 1)["id"]
    cubso = item0["classification"]["id"]
    por_proveedor = por_award.select(
        "ocid", "nomenclatura", "entidad", "categoria", "departamento",
        F.col("a.id").alias("item"), item0["description"].alias("descripcion"),
        F.coalesce(F.substring(unspsc, 1, 2), F.substring(cubso, 1, 2)).alias("clasificacion"),
        F.col("a.value.amount").cast("string").alias("monto"), F.col("a.value.currency").alias("moneda"),
        F.col("a.date").alias("fecha_buena_pro"), F.col("a.status").alias("estado_adjudicacion"),
        F.explode_outer("a.suppliers").alias("s"))
    return por_proveedor.select("*", F.col("s.id").alias("ruc_proveedor"),
                                F.col("s.name").alias("nombre_proveedor")).drop("s")


def transformar(plano, sal: str):
    """plano: salida de aplanar(). Devuelve (en periodo sin duplicados, aceptados, rechazados)."""
    inicio, fin = rutas.negocio("periodo_inicio"), rutas.negocio("periodo_fin")
    sel = plano
    df = (sel
          # PE-RUC-20123456789 → 20123456789; los consorcios (código SEACE de 6-7 dígitos) quedan nulos
          .withColumn("ruc", F.nullif(F.regexp_extract("ruc_proveedor", r"^PE-RUC-(\d{11})$", 1), F.lit("")))
          .withColumn("monto", F.col("monto").cast("decimal(18,2)"))
          .withColumn("moneda", F.upper(F.trim("moneda")))
          .withColumn("fecha_buena_pro", F.to_date(F.substring("fecha_buena_pro", 1, 10)))  # OCDS usa ISO 8601
          .filter(F.col("fecha_buena_pro").between(F.lit(inicio).cast("date"), F.lit(fin).cast("date")))
          .withColumn("anio", F.year("fecha_buena_pro"))
          .withColumn("departamento", F.upper(F.trim("departamento")))
          .withColumn("entidad", F.upper(F.trim("entidad")))
          .withColumn("descripcion", F.trim(F.regexp_replace("descripcion", r"\s+", " ")))
          .withColumn("categoria", F.lower(F.trim("categoria")))
          .withColumn("clasificacion", F.trim("clasificacion")))
    df = df.dropDuplicates(["ocid", "item", "ruc"]).cache()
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
        plano = aplanar(leer_bronze(spark)).cache()   # el JSON con gzip se lee una sola vez
        c.entrada = plano.count()   # adjudicación × proveedor, todas las fechas presentes en los archivos
        df, aceptados, rechazados = transformar(plano, obtener_sal())
        total = df.count()
        (aceptados.write.mode("overwrite").partitionBy("anio", "departamento")
         .parquet(rutas.ruta("ocds")))
        rechazados.write.mode("overwrite").parquet(rutas.ruta("rechazados", "ocds"))
        c.salida = spark.read.parquet(rutas.ruta("ocds")).count()
        c.detalle = (f"periodo={rutas.negocio('periodo_inicio')}..{rutas.negocio('periodo_fin')}; "
                     f"en_periodo_sin_duplicados={total}; rechazados={total - c.salida}")
        guardar_resumen(resumen_reglas(total, spark.read.parquet(rutas.ruta("rechazados", "ocds")), "ocds")
                        + completitud(df, ["ruc", "monto", "fecha_buena_pro", "clasificacion", "departamento"], "ocds"))
    if propia:
        spark.stop()


if __name__ == "__main__":
    main()
