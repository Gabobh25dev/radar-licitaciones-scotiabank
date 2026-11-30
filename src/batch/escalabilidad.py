"""Prueba de escalabilidad (sección 3.7): réplica 10x y 100x de las adjudicaciones reales.

Las réplicas se escriben en <raiz>/escalabilidad/xN, fuera de silver y gold: nunca alimentan
el análisis ni el modelo. Sobre cada réplica se corre el mismo trabajo del pipeline
(unión optimizada con SUNAT + perfil de proveedores) y se mide el tiempo.

Uso: spark-submit --master yarn src/batch/escalabilidad.py --factores 1 10 100 --repeticiones 3 [--limpiar]
Salida: evidencias/escalabilidad.csv (la memoria por ejecutor se toma de la configuración; el pico real, de Spark UI)
"""
import argparse
import csv
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.batch import utilidades as u  # noqa: E402
from src.batch.gold_perfil_y_dimensional import perfil_proveedor  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def replicar(spark, factor: int) -> str:
    destino = rutas.ruta("escalabilidad", f"x{factor}")
    assert "/silver" not in destino and "/gold" not in destino, "las réplicas no pueden ir a silver ni a gold"
    ocds = spark.read.parquet(rutas.ruta("ocds"))
    rep = ocds.crossJoin(spark.range(factor).withColumnRenamed("id", "replica"))
    rep.write.mode("overwrite").parquet(destino)
    return destino


def trabajo(spark, ruta_replica: str):
    ocds = spark.read.parquet(ruta_replica)
    sunat = spark.read.parquet(rutas.ruta("sunat")).select(
        "id_proveedor", "estado", "condicion", "ubigeo", "departamento_cod", "provincia_cod")
    sunat_f = sunat.join(ocds.select("id_proveedor").distinct(), "id_proveedor", "left_semi")
    unido = ocds.join(F.broadcast(sunat_f), "id_proveedor", "left")
    corte = unido.agg(F.max("fecha_buena_pro")).collect()[0][0].isoformat()
    perfil_proveedor(unido, corte).write.mode("overwrite").format("noop").save()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--factores", type=int, nargs="+", default=[1, 10, 100])
    ap.add_argument("--repeticiones", type=int, default=3)
    ap.add_argument("--limpiar", action="store_true", help="borra las réplicas al terminar")
    a = ap.parse_args()
    spark = crear_spark("escalabilidad")
    conf = spark.sparkContext.getConf()
    archivo = rutas.ruta_local("evidencias", "escalabilidad.csv")
    nuevo = not archivo.exists()
    with corrida_batch("escalabilidad") as c, open(archivo, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(["fecha", "factor", "repeticion", "filas", "megabytes", "segundos_replica", "segundos_trabajo",
                        "master", "ejecutores", "nucleos_ejecutor", "memoria_ejecutor"])
        for factor in a.factores:
            t0 = time.perf_counter()
            ruta = replicar(spark, factor)
            seg_rep = time.perf_counter() - t0
            filas = spark.read.parquet(ruta).count()
            mb = round(u.bytes_en(spark, ruta) / 1_000_000, 1)
            for r in range(1, a.repeticiones + 1):
                spark.catalog.clearCache()
                t1 = time.perf_counter()
                trabajo(spark, ruta)
                seg = time.perf_counter() - t1
                w.writerow([datetime.now().isoformat(timespec="seconds"), factor, r, filas, mb, f"{seg_rep:.2f}",
                            f"{seg:.2f}", spark.sparkContext.master, conf.get("spark.executor.instances", ""),
                            conf.get("spark.executor.cores", ""), conf.get("spark.executor.memory", "")])
                f.flush()
                print(f"x{factor} repetición {r}: {filas} filas, {seg:.2f} s")
            if a.limpiar:
                u.borrar(spark, ruta)
        c.detalle = f"factores={a.factores}"
    spark.stop()


if __name__ == "__main__":
    main()
