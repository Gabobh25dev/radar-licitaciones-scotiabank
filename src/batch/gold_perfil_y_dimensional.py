"""Silver → gold: perfil de cada proveedor y modelo dimensional (estrella).

Perfil (a una fecha de corte, por defecto la última fecha de buena pro del histórico):
  n_adj_365, monto_365, entidades_365, n_adj_90, dias_desde_ultima y rubro_principal.
Estrella: hecho_adjudicacion (grano: una adjudicación de un ítem a un proveedor)
  con dim_proveedor, dim_entidad, dim_tiempo, dim_rubro y dim_ubicacion.

Uso: spark-submit --master yarn src/batch/gold_perfil_y_dimensional.py [--fecha-corte AAAA-MM-DD]
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def perfil_proveedor(adj, fecha_corte, ventana_dias: int = 365):
    corte = F.lit(fecha_corte).cast("date")
    hist = adj.filter((F.col("fecha_buena_pro") <= corte) &
                      (F.col("fecha_buena_pro") > F.date_sub(corte, ventana_dias)))
    rubro = (hist.groupBy("id_proveedor", "clasificacion").count()
             .withColumn("r", F.row_number().over(Window.partitionBy("id_proveedor").orderBy(F.desc("count"))))
             .filter("r = 1").select("id_proveedor", F.col("clasificacion").alias("rubro_principal")))
    agregado = hist.groupBy("id_proveedor").agg(
        F.count("*").alias("n_adj_365"),
        F.sum(F.when(F.col("moneda") == "PEN", F.col("monto"))).alias("monto_365"),
        F.countDistinct("entidad").alias("entidades_365"),
        F.sum(F.when(F.col("fecha_buena_pro") > F.date_sub(corte, 90), 1).otherwise(0)).alias("n_adj_90"),
        F.max("fecha_buena_pro").alias("ultima_adjudicacion"),
        F.first("nombre_proveedor", ignorenulls=True).alias("nombre"),
        F.first("es_persona_natural", ignorenulls=True).alias("es_persona_natural"),
        F.first("estado", ignorenulls=True).alias("estado"),
        F.first("condicion", ignorenulls=True).alias("condicion"),
        F.first("departamento_cod", ignorenulls=True).alias("departamento_cod"),
        F.first("provincia_cod", ignorenulls=True).alias("provincia_cod"),
        *([F.max(F.col("es_mype").cast("boolean")).alias("es_mype")] if "es_mype" in adj.columns else []),
    )
    return (agregado.join(rubro, "id_proveedor", "left")
            .withColumn("dias_desde_ultima", F.datediff(corte, "ultima_adjudicacion"))
            .withColumn("fecha_corte", corte))


def estrella(adj):
    clave = lambda *c: F.xxhash64(*c)  # noqa: E731  clave sustituta estable
    hecho = adj.select(
        "ocid", "item", "id_proveedor",
        clave("entidad").alias("id_entidad"),
        F.date_format("fecha_buena_pro", "yyyyMMdd").cast("int").alias("id_tiempo"),
        clave("clasificacion").alias("id_rubro"),
        "ubigeo", "monto", "moneda", "anio")
    dims = {
        "dim_proveedor": adj.groupBy("id_proveedor").agg(
            F.first("nombre_proveedor", ignorenulls=True).alias("nombre"),
            F.first("es_persona_natural", ignorenulls=True).alias("es_persona_natural"),
            F.first("estado", ignorenulls=True).alias("estado"),
            F.first("condicion", ignorenulls=True).alias("condicion"),
            F.first("ubigeo", ignorenulls=True).alias("ubigeo")),
        "dim_entidad": adj.groupBy(clave("entidad").alias("id_entidad")).agg(
            F.first("entidad").alias("entidad"), F.first("departamento").alias("departamento")),
        "dim_tiempo": adj.select("fecha_buena_pro").distinct().select(
            F.date_format("fecha_buena_pro", "yyyyMMdd").cast("int").alias("id_tiempo"),
            F.col("fecha_buena_pro").alias("fecha"), F.year("fecha_buena_pro").alias("anio"),
            F.quarter("fecha_buena_pro").alias("trimestre"), F.month("fecha_buena_pro").alias("mes"),
            F.weekofyear("fecha_buena_pro").alias("semana")),
        "dim_rubro": adj.groupBy(clave("clasificacion").alias("id_rubro")).agg(
            F.first("clasificacion").alias("clasificacion"), F.first("categoria").alias("categoria")),
        "dim_ubicacion": adj.select("ubigeo", "departamento_cod", "provincia_cod").dropna(subset=["ubigeo"]).distinct(),
    }
    return hecho, dims


def main(spark=None, fecha_corte=None):
    propia = spark is None
    spark = spark or crear_spark("gold")
    with corrida_batch("gold_perfil_y_dimensional") as c:
        adj = spark.read.parquet(rutas.ruta("adjudicaciones"))
        c.entrada = adj.count()
        corte = fecha_corte or adj.agg(F.max("fecha_buena_pro")).collect()[0][0].isoformat()
        perfil = perfil_proveedor(adj, corte, rutas.negocio("ventana_perfil_dias"))
        perfil.write.mode("overwrite").parquet(rutas.ruta("perfil_proveedor"))
        hecho, dims = estrella(adj)
        hecho.write.mode("overwrite").partitionBy("anio").parquet(rutas.ruta("hecho_adjudicacion"))
        for nombre, df in dims.items():
            df.write.mode("overwrite").parquet(rutas.ruta(nombre))
        c.salida = spark.read.parquet(rutas.ruta("perfil_proveedor")).count()
        c.detalle = f"fecha_corte={corte}; proveedores_en_perfil={c.salida}"
    if propia:
        spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--fecha-corte")
    main(fecha_corte=ap.parse_args().fecha_corte)
