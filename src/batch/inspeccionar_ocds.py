"""Imprime el esquema real de los archivos en bronze para completar src/batch/columnas_ocds.py.

Uso (VM):
  spark-submit --master yarn src/batch/inspeccionar_ocds.py            # OCDS (CSV o JSONL)
  spark-submit --master yarn src/batch/inspeccionar_ocds.py --sunat    # padrón de la SUNAT
No muestra filas completas: solo columnas, tipos, porcentaje de nulos y un valor de ejemplo
de las columnas cuyo nombre sugiere RUC, montos, fechas, clasificación o ubicación.
"""
import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.batch.columnas_ocds import LECTURA_OCDS, LECTURA_SUNAT  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402

PISTAS = re.compile(r"ruc|supplier|tenderer|proveedor|amount|monto|value|date|fecha|class|categor|"
                    r"region|depart|locality|ubigeo|ocid|buyer|entidad|status|estado|mype|item|descrip",
                    re.IGNORECASE)


def resumen(df, n=5000):
    muestra = df.limit(n).cache()
    total = muestra.count()
    print(f"\nColumnas: {len(df.columns)} · filas en la muestra: {total}")
    nulos = muestra.select([F.sum(F.col(f"`{c}`").isNull().cast("int")).alias(c) for c in df.columns]).collect()[0]
    for campo in df.schema.fields:
        c = campo.name
        pct = 100 * (nulos[c] or 0) / total if total else 0
        ejemplo = ""
        if PISTAS.search(c):
            fila = muestra.select(F.col(f"`{c}`")).dropna().limit(1).collect()
            ejemplo = str(fila[0][0])[:60] if fila else ""
        print(f"  {c:55s} {campo.dataType.simpleString():12s} nulos={pct:5.1f}%  {ejemplo}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sunat", action="store_true")
    a = ap.parse_args()
    spark = crear_spark("inspeccionar")
    if a.sunat:
        ruta = rutas.ruta("sunat_crudo")
        df = spark.read.options(**LECTURA_SUNAT).option("recursiveFileLookup", "true").csv(ruta)
    else:
        ruta = rutas.ruta("ocds_crudo")
        jsonl = spark.read.option("recursiveFileLookup", "true").text(ruta).limit(1).collect()
        primera = jsonl[0][0].lstrip() if jsonl else ""
        if primera.startswith("{"):
            df = spark.read.option("recursiveFileLookup", "true").json(ruta)
            print("Formato detectado: JSON / JSONL (campos anidados; ver el esquema completo abajo)")
            df.printSchema()
        else:
            df = spark.read.options(**LECTURA_OCDS).option("recursiveFileLookup", "true").csv(ruta)
            print("Formato detectado: CSV")
    print(f"Ruta: {ruta}")
    print(f"Filas totales: {df.count()}")
    resumen(df)
    spark.stop()


if __name__ == "__main__":
    main()
