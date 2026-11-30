"""Volumen real de las fuentes en bronze (secciones 1.7 y 3.1) y ficha de procedencia.

- evidencias/volumen_fuentes.csv: filas, archivos y megabytes por fuente (la lee la página de inicio).
- metadatos/ficha_procedencia.csv: una fila por archivo descargado, con los datos de
  metadatos/descargas.csv (URL, fecha, SHA-256, bytes) y los registros contados aquí en bronze.

Registros: OCDS = procesos de contratación (una línea JSON por proceso);
SUNAT = contribuyentes (líneas del padrón menos el encabezado).

Uso: spark-submit --master yarn src/batch/volumen_fuentes.py
"""
import csv
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.batch import utilidades as u  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402

COLUMNAS_FICHA = ["id_fuente", "nombre_conjunto", "origen", "entidad_publicadora", "enlace", "fecha_obtencion",
                  "licencia_o_condiciones", "periodo_cubierto", "numero_registros", "tamano_bytes", "formato",
                  "sha256", "archivo", "observaciones"]

FUENTES = {
    "ocds": {
        "nombre": "OECE · OCDS", "tabla": "ocds_crudo", "encabezado": 0,
        "conjunto": "Contrataciones Abiertas del Perú (OCDS 1.1, compiled releases)",
        "origen": "OCP Data Registry, publicación 135 (réplica mensual de contratacionesabiertas.oece.gob.pe/descargas)",
        "publicadora": "Organismo Especializado para las Contrataciones Públicas Eficientes (OECE)",
        "licencia": "CC BY 4.0", "formato": "JSON Lines comprimido con gzip",
        "obs": "Archivo anual agrupado por la fecha de última actualización del proceso; "
               "registros = procesos de contratación",
    },
    "sunat": {
        "nombre": "SUNAT · Padrón reducido RUC", "tabla": "sunat_crudo", "encabezado": 1,
        "conjunto": "Padrón reducido del RUC",
        "origen": "https://www.sunat.gob.pe/descargaPRR/mrc137_padron_reducido.html",
        "publicadora": "Superintendencia Nacional de Aduanas y de Administración Tributaria (SUNAT)",
        "licencia": "Información pública de libre descarga (SUNAT)", "formato": "ZIP con texto delimitado por «|» (ISO-8859-1)",
        "obs": "registros = contribuyentes (líneas menos el encabezado)",
    },
}


def lineas_por_archivo(spark, ruta: str) -> dict[str, int]:
    df = spark.read.option("recursiveFileLookup", "true").text(ruta)
    filas = df.groupBy(F.input_file_name().alias("f")).count().collect()
    return {r["f"].rstrip("/").split("/")[-1]: r["count"] for r in filas}


def leer_descargas() -> list[dict]:
    archivo = rutas.ruta_local("metadatos", "descargas.csv")
    if not archivo.exists():
        return []
    with open(archivo, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main(spark=None):
    propia = spark is None
    spark = spark or crear_spark("volumen_fuentes")
    with corrida_batch("volumen_fuentes") as c:
        filas, ficha = [], []
        descargas = leer_descargas()
        for clave, info in FUENTES.items():
            ruta = rutas.ruta(info["tabla"])
            if not u.existe(spark, ruta):
                continue
            por_archivo = lineas_por_archivo(spark, ruta)
            registros = {a: n - info["encabezado"] for a, n in por_archivo.items()}
            filas.append([info["nombre"], u.archivos_en(spark, ruta), sum(registros.values()),
                          round(u.bytes_en(spark, ruta) / 1_000_000, 1), datetime.now().isoformat(timespec="seconds")])
            for d in (d for d in descargas if d["fuente"] == clave):
                destinos = [x.rstrip("/").split("/")[-1] for x in d["destinos_bronze"].split(";") if x]
                n = sum(registros.get(x, 0) for x in destinos)
                anio = d["archivo"].split(".")[0]
                periodo = (f"procesos con última actualización en {anio}" if clave == "ocds"
                           else f"padrón vigente al {d['fecha_obtencion'][:10]}")
                ficha.append({
                    "id_fuente": f"{clave}_{anio}" if clave == "ocds" else f"sunat_{d['fecha_obtencion'][:10]}",
                    "nombre_conjunto": info["conjunto"], "origen": info["origen"],
                    "entidad_publicadora": info["publicadora"], "enlace": d["url"],
                    "fecha_obtencion": d["fecha_obtencion"], "licencia_o_condiciones": info["licencia"],
                    "periodo_cubierto": periodo, "numero_registros": n, "tamano_bytes": d["bytes"],
                    "formato": info["formato"], "sha256": d["sha256"], "archivo": d["archivo"],
                    "observaciones": f"{info['obs']}; vía {d['via']}",
                })
        with open(rutas.ruta_local("evidencias", "volumen_fuentes.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["fuente", "archivos", "filas", "megabytes", "fecha_medicion"])
            w.writerows(filas)
        with open(rutas.ruta_local("metadatos", "ficha_procedencia.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=COLUMNAS_FICHA)
            w.writeheader()
            w.writerows(ficha)
        c.salida = sum(f[2] for f in filas)
        c.detalle = f"archivos_en_ficha={len(ficha)}"
    if propia:
        spark.stop()


if __name__ == "__main__":
    main()
