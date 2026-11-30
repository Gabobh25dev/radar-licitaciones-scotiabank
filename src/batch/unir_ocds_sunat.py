"""Unión OCDS + SUNAT por id_proveedor, con la optimización medida de la sección 3.6.

- modo base: join sort-merge contra el padrón completo (difusión desactivada).
- modo optimizado: el padrón se filtra a los proveedores presentes en el OCDS (left semi join)
  y la tabla resultante, pequeña, se difunde (broadcast).

Uso:
  spark-submit --master yarn src/batch/unir_ocds_sunat.py                       # escribe silver/adjudicaciones
  spark-submit --master yarn src/batch/unir_ocds_sunat.py --comparar --repeticiones 3 [--esperar]
"""
import argparse
import csv
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.calidad.reglas import aplicar_reglas, guardar_resumen, reglas_sunat, resumen_reglas  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402

COLS_SUNAT = ["id_proveedor", "estado", "condicion", "ubigeo", "departamento_cod", "provincia_cod"]


def unir(spark, modo: str):
    ocds = spark.read.parquet(rutas.ruta("ocds"))
    sunat = spark.read.parquet(rutas.ruta("sunat")).select(*COLS_SUNAT)
    if modo == "base":
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
        return ocds.join(sunat, "id_proveedor", "left"), None
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")
    presentes = ocds.select("id_proveedor").distinct()
    sunat_filtrado = sunat.join(presentes, "id_proveedor", "left_semi")
    return ocds.join(F.broadcast(sunat_filtrado), "id_proveedor", "left"), sunat_filtrado


def comparar(spark, repeticiones: int):
    archivo = rutas.ruta_local("evidencias", "optimizacion_broadcast.csv")
    nuevo = not archivo.exists()
    with open(archivo, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(["fecha", "modo", "repeticion", "segundos", "filas_resultado", "filas_padron_usadas"])
        for modo in ("base", "optimizado"):
            for r in range(1, repeticiones + 1):
                spark.catalog.clearCache()
                unido, filtrado = unir(spark, modo)
                t0 = time.perf_counter()
                unido.write.mode("overwrite").format("noop").save()   # fuerza la ejecución completa
                seg = time.perf_counter() - t0
                filas_padron = filtrado.count() if filtrado is not None else \
                    spark.read.parquet(rutas.ruta("sunat")).count()
                w.writerow([datetime.now().isoformat(timespec="seconds"), modo, r, f"{seg:.2f}",
                            unido.count(), filas_padron])
                print(f"{modo:10s} repetición {r}: {seg:.2f} s")
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")


def main(spark=None):
    propia = spark is None
    spark = spark or crear_spark("unir_ocds_sunat")
    with corrida_batch("unir_ocds_sunat") as c:
        unido, filtrado = unir(spark, "optimizado")
        total = unido.count()
        c.entrada = total
        aceptados, rechazados = aplicar_reglas(unido, reglas_sunat())
        aceptados.write.mode("overwrite").partitionBy("anio", "departamento").parquet(rutas.ruta("adjudicaciones"))
        rechazados.write.mode("overwrite").parquet(rutas.ruta("rechazados", "sunat"))
        c.salida = spark.read.parquet(rutas.ruta("adjudicaciones")).count()
        c.detalle = f"padron_filtrado={filtrado.count()}; rechazados={total - c.salida}"
        guardar_resumen(resumen_reglas(total, spark.read.parquet(rutas.ruta("rechazados", "sunat")), "union_sunat"))
    if propia:
        spark.stop()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--comparar", action="store_true")
    ap.add_argument("--repeticiones", type=int, default=3)
    ap.add_argument("--esperar", action="store_true",
                    help="al terminar, imprime el plan físico y deja la Spark UI abierta hasta pulsar Enter")
    a = ap.parse_args()
    if a.comparar:
        s = crear_spark("optimizacion_broadcast")
        with corrida_batch("optimizacion_broadcast"):
            comparar(s, a.repeticiones)
        if a.esperar:
            unido, _ = unir(s, "optimizado")
            unido.write.mode("overwrite").format("noop").save()   # deja la consulta en la pestaña SQL
            unido.explain(mode="formatted")
            input("Spark UI abierta (pestaña SQL / DataFrame). Pulsa Enter para cerrar… ")
        s.stop()
    else:
        main()
