"""Reglas de calidad y seudonimización como expresiones de Spark (sin UDF de Python).

Las mismas funciones se usan en la capa batch (src/batch) y en la de velocidad
(src/streaming/consumidor_spark.py), de modo que un registro se valida igual en los dos caminos.
"""
from __future__ import annotations

import csv
from datetime import datetime

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.calidad.ruc import PESOS, PREFIJO_PERSONA_NATURAL, PREFIJOS_VALIDOS
from src.comun import rutas

TEXTO_PERSONA_NATURAL = "PERSONA NATURAL CON NEGOCIO"


def ruc_valido(col: str | Column) -> Column:
    """True si el RUC tiene 11 dígitos, prefijo válido y dígito verificador correcto."""
    c = F.col(col) if isinstance(col, str) else col
    suma = sum(F.substring(c, i + 1, 1).cast("int") * p for i, p in enumerate(PESOS))
    dv = F.lit(11) - (suma % 11)
    dv = F.when(dv == 10, 0).when(dv == 11, 1).otherwise(dv)
    return (c.rlike(r"^\d{11}$")
            & F.substring(c, 1, 2).isin(*PREFIJOS_VALIDOS)
            & (dv == F.substring(c, 11, 1).cast("int")))


def id_proveedor(col: str | Column, sal: str) -> Column:
    """RUC 10 → SHA-256(sal + ruc); RUC 20 y demás se conservan."""
    c = F.col(col) if isinstance(col, str) else col
    return F.when(c.startswith(PREFIJO_PERSONA_NATURAL), F.sha2(F.concat(F.lit(sal), c), 256)).otherwise(c)


def nombre_publicable(col_nombre: str, col_ruc: str) -> Column:
    """Oculta el nombre de las personas naturales (RUC 10)."""
    return F.when(F.col(col_ruc).startswith(PREFIJO_PERSONA_NATURAL), F.lit(TEXTO_PERSONA_NATURAL)) \
            .otherwise(F.upper(F.trim(F.col(col_nombre))))


def reglas_adjudicacion(col_ruc="ruc", col_monto="monto", col_fecha="fecha_buena_pro") -> dict[str, Column]:
    """Reglas que no dependen de SUNAT. Cada expresión es True cuando el registro FALLA la regla."""
    return {
        "ruc_invalido": ~F.coalesce(ruc_valido(col_ruc), F.lit(False)),
        "monto_no_positivo": F.coalesce(F.col(col_monto) <= 0, F.lit(True)),
        "fecha_futura_o_nula": F.coalesce(F.col(col_fecha) > F.current_date(), F.lit(True)),
    }


def reglas_sunat(col_estado="estado", col_condicion="condicion") -> dict[str, Column]:
    """Reglas que se aplican después de unir con el padrón de la SUNAT."""
    return {
        "sin_coincidencia_sunat": F.col(col_estado).isNull(),
        "contribuyente_no_activo": F.coalesce(F.upper(F.trim(F.col(col_estado))) != "ACTIVO", F.lit(False)),
        "domicilio_no_habido": F.coalesce(F.upper(F.trim(F.col(col_condicion))) != "HABIDO", F.lit(False)),
    }


def aplicar_reglas(df: DataFrame, reglas: dict[str, Column]) -> tuple[DataFrame, DataFrame]:
    """Separa aceptados y rechazados; los rechazados llevan la lista de motivos."""
    motivos = F.array_compact(F.array(*[F.when(cond, F.lit(nombre)) for nombre, cond in reglas.items()]))
    marcado = df.withColumn("motivos_rechazo", motivos)
    aceptados = marcado.filter(F.size("motivos_rechazo") == 0).drop("motivos_rechazo")
    rechazados = marcado.filter(F.size("motivos_rechazo") > 0)
    return aceptados, rechazados


def resumen_reglas(total: int, rechazados: DataFrame, etapa: str) -> list[dict]:
    """Conteo de rechazados por regla (un registro puede fallar varias)."""
    filas = (rechazados.select(F.explode("motivos_rechazo").alias("regla"))
             .groupBy("regla").count().collect())
    return [{"etapa": etapa, "regla": f["regla"], "rechazados": f["count"], "total_evaluado": total,
             "porcentaje": round(100 * f["count"] / total, 3) if total else None} for f in filas]


def completitud(df: DataFrame, columnas: list[str], etapa: str) -> list[dict]:
    total = df.count()
    exprs = [F.sum(F.when(F.col(c).isNotNull(), 1).otherwise(0)).alias(c) for c in columnas]
    fila = df.agg(*exprs).collect()[0].asDict() if total else {c: 0 for c in columnas}
    return [{"etapa": etapa, "regla": f"completitud_{c}", "rechazados": total - (fila[c] or 0),
             "total_evaluado": total, "porcentaje": round(100 * (fila[c] or 0) / total, 3) if total else None}
            for c in columnas]


def guardar_resumen(filas: list[dict]) -> None:
    """Agrega filas a evidencias/calidad_reglas.csv."""
    archivo = rutas.ruta_local("evidencias", "calidad_reglas.csv")
    archivo.parent.mkdir(parents=True, exist_ok=True)
    nuevo = not archivo.exists()
    with open(archivo, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["fecha", "etapa", "regla", "rechazados", "total_evaluado", "porcentaje"])
        if nuevo:
            w.writeheader()
        hoy = datetime.now().isoformat(timespec="seconds")
        for fila in filas:
            w.writerow({"fecha": hoy, **fila})
