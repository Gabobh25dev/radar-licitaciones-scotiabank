"""Línea base de mercado (sección 1.4): adjudicaciones y monto a proveedores de La Libertad en un año.

Proveedor de La Libertad = domicilio fiscal con ubigeo 13 en el padrón de la SUNAT.
Uso: spark-submit --master yarn src/batch/linea_base_mercado.py [--anio 2025]
Salida: evidencias/linea_base_mercado.csv
"""
import argparse
import csv
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def main(spark=None, anio: int = 2025):
    propia = spark is None
    spark = spark or crear_spark("linea_base_mercado")
    depto = rutas.negocio("departamento_foco")
    with corrida_batch("linea_base_mercado") as c:
        adj = spark.read.parquet(rutas.ruta("adjudicaciones")).filter(F.col("anio") == anio)
        c.entrada = adj.count()
        ll = adj.filter(F.col("departamento_cod") == depto)
        filas = (ll.groupBy("moneda").agg(F.count("*").alias("adjudicaciones"),
                                           F.countDistinct("id_proveedor").alias("proveedores"),
                                           F.countDistinct("entidad").alias("entidades"),
                                           F.sum("monto").alias("monto"))
                 .orderBy("moneda").collect())
        archivo = rutas.ruta_local("evidencias", "linea_base_mercado.csv")
        with open(archivo, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["fecha_calculo", "anio", "departamento_cod", "criterio", "moneda",
                        "adjudicaciones", "proveedores", "entidades", "monto"])
            for r in filas:
                w.writerow([datetime.now().isoformat(timespec="seconds"), anio, depto,
                            "domicilio fiscal del proveedor (SUNAT)", r["moneda"], r["adjudicaciones"],
                            r["proveedores"], r["entidades"], r["monto"]])
        c.salida = sum(r["adjudicaciones"] for r in filas)
        c.detalle = f"anio={anio}; departamento={depto}"
    if propia:
        spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--anio", type=int, default=2025)
    main(anio=ap.parse_args().anio)
