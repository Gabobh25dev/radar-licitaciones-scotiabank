"""Diccionario único de columnas de las fuentes.

OCDS (OECE). La descarga masiva por año es JSON Lines comprimido con gzip: una línea por proceso
de contratación (compiled release del estándar OCDS 1.1). Los nombres de abajo se verificaron
sobre los archivos reales 2023 a 2026 descargados el 30/11/2026 (inspeccionar_ocds.py imprime el
esquema completo). Grano de silver: una adjudicación (award) a un proveedor.

Padrón reducido del RUC (SUNAT). Texto separado por «|», ISO-8859-1, 15 campos por línea con «|»
final. Los cinco primeros son RUC, nombre o razón social, estado, condición de domicilio y ubigeo.
"""
from __future__ import annotations

MARCADOR = "[COLUMNA OCDS"

# Columna lógica del proyecto → ruta del campo en el JSON del OCDS (verificada en los archivos reales)
OCDS = {
    "ocid": "ocid",
    "nomenclatura": "tender.title",                       # p. ej. AS-SM-12-2025-MPT/CS-1
    "entidad": "buyer.name",
    "item": "awards[].id",                                # identificador de la adjudicación
    "descripcion": "awards[].items[0].description",
    "ruc_proveedor": "awards[].suppliers[].id",           # PE-RUC-20xxxxxxxxx; los consorcios traen un código SEACE
    "nombre_proveedor": "awards[].suppliers[].name",
    "monto": "awards[].value.amount",
    "moneda": "awards[].value.currency",
    "fecha_buena_pro": "awards[].date",                   # ISO 8601 con zona -05:00
    "categoria": "tender.mainProcurementCategory",        # goods, services, works
    "clasificacion": "segmento UNSPSC (2 dígitos) de awards[].items[0].additionalClassifications[scheme=UNSPSC].id; "
                     "si falta, de los 8 primeros dígitos de awards[].items[0].classification.id (CUBSO)",
    "departamento": "parties[roles contiene buyer].address.department",
    "estado_adjudicacion": "awards[].status",             # el OECE no lo publica (nulo en 2023-2026)
}

# El OCDS del OECE no publica un indicador MYPE ni fecha de contrato por adjudicación en este grano
OCDS_OPCIONALES: dict[str, str] = {}

# Padrón de la SUNAT: sin encabezado (la primera línea se descarta porque «RUC» no pasa la validación)
# y sin comillas (algunas razones sociales llevan comillas sueltas).
LECTURA_SUNAT = {"header": "false", "sep": "|", "encoding": "ISO-8859-1", "quote": ""}
POSICIONES_SUNAT = {"ruc": 0, "nombre": 1, "estado": 2, "condicion": 3, "ubigeo": 4}


def esquema_ocds():
    """Solo los campos que usa el pipeline; Spark ignora el resto del JSON."""
    from pyspark.sql import types as T
    S = T.StringType()
    clasif = T.StructType([T.StructField("id", S), T.StructField("scheme", S), T.StructField("description", S)])
    item = T.StructType([T.StructField("description", S), T.StructField("classification", clasif),
                         T.StructField("additionalClassifications", T.ArrayType(clasif))])
    award = T.StructType([
        T.StructField("id", S), T.StructField("date", S), T.StructField("status", S),
        T.StructField("value", T.StructType([T.StructField("amount", T.DoubleType()),
                                             T.StructField("currency", S)])),
        T.StructField("suppliers", T.ArrayType(T.StructType([T.StructField("id", S), T.StructField("name", S)]))),
        T.StructField("items", T.ArrayType(item)),
    ])
    party = T.StructType([T.StructField("id", S), T.StructField("roles", T.ArrayType(S)),
                          T.StructField("address", T.StructType([T.StructField("department", S)]))])
    return T.StructType([
        T.StructField("ocid", S),
        T.StructField("buyer", T.StructType([T.StructField("id", S), T.StructField("name", S)])),
        T.StructField("parties", T.ArrayType(party)),
        T.StructField("tender", T.StructType([T.StructField("title", S),
                                              T.StructField("mainProcurementCategory", S)])),
        T.StructField("awards", T.ArrayType(award)),
    ])


def pendientes() -> list[str]:
    return [k for k, v in OCDS.items() if v.startswith(MARCADOR)]


def verificar() -> None:
    faltan = pendientes()
    if faltan:
        raise SystemExit(
            "Faltan columnas reales del OCDS en src/batch/columnas_ocds.py: " + ", ".join(faltan)
            + ". Corre primero: spark-submit src/batch/inspeccionar_ocds.py")


def opcionales_disponibles() -> dict[str, str]:
    return {k: v for k, v in OCDS_OPCIONALES.items() if not v.startswith(MARCADOR)}
