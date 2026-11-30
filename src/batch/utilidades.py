"""Funciones de apoyo de la capa batch: sistema de archivos (HDFS o local) y conteos."""
from __future__ import annotations

def _fs(spark, ruta: str):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(ruta)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()), p


def existe(spark, ruta: str) -> bool:
    fs, p = _fs(spark, ruta)
    return fs.exists(p)


def bytes_en(spark, ruta: str) -> int:
    fs, p = _fs(spark, ruta)
    return int(fs.getContentSummary(p).getLength()) if fs.exists(p) else 0


def archivos_en(spark, ruta: str) -> int:
    fs, p = _fs(spark, ruta)
    return int(fs.getContentSummary(p).getFileCount()) if fs.exists(p) else 0


def borrar(spark, ruta: str) -> None:
    fs, p = _fs(spark, ruta)
    if fs.exists(p):
        fs.delete(p, True)
