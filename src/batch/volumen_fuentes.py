"""Volumen real de las fuentes en bronze (secciones 1.7 y 3.1): filas, archivos y megabytes.

Uso: spark-submit --master yarn src/batch/volumen_fuentes.py
Salida: evidencias/volumen_fuentes.csv (la lee la página de inicio de la app)
"""
import csv
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.batch import utilidades as u  # noqa: E402
from src.batch.columnas_ocds import LECTURA_OCDS, LECTURA_SUNAT  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def main(spark=None):
    propia = spark is None
    spark = spark or crear_spark("volumen_fuentes")
    fuentes = {
        "OECE · OCDS": (rutas.ruta("ocds_crudo"), LECTURA_OCDS),
        "SUNAT · Padrón reducido RUC": (rutas.ruta("sunat_crudo"), LECTURA_SUNAT),
    }
    with corrida_batch("volumen_fuentes") as c:
        filas = []
        for nombre, (ruta, opciones) in fuentes.items():
            if not u.existe(spark, ruta):
                continue
            n = spark.read.options(**opciones).option("recursiveFileLookup", "true").csv(ruta).count()
            filas.append([nombre, u.archivos_en(spark, ruta), n, round(u.bytes_en(spark, ruta) / 1_000_000, 1),
                          datetime.now().isoformat(timespec="seconds")])
        with open(rutas.ruta_local("evidencias", "volumen_fuentes.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["fuente", "archivos", "filas", "megabytes", "fecha_medicion"])
            w.writerows(filas)
        c.salida = sum(f[2] for f in filas)
    if propia:
        spark.stop()


if __name__ == "__main__":
    main()
