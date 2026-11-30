"""Diccionario único de columnas de las fuentes.

Los nombres reales del OCDS se completan después de correr src/batch/inspeccionar_ocds.py
sobre el archivo descargado. Mientras un valor tenga el marcador [COLUMNA OCDS: …], los
scripts se detienen con un mensaje claro en lugar de inventar una columna.
"""
from __future__ import annotations

MARCADOR = "[COLUMNA OCDS"

# Columna lógica del proyecto → nombre de la columna en el CSV del OCDS
OCDS = {
    "ocid": "[COLUMNA OCDS: identificador ocid del proceso]",
    "nomenclatura": "[COLUMNA OCDS: nomenclatura del procedimiento]",
    "entidad": "[COLUMNA OCDS: nombre de la entidad contratante (buyer)]",
    "item": "[COLUMNA OCDS: identificador del ítem o de la adjudicación]",
    "descripcion": "[COLUMNA OCDS: descripción del ítem u objeto]",
    "ruc_proveedor": "[COLUMNA OCDS: RUC del proveedor ganador, p. ej. PE-RUC-…]",
    "nombre_proveedor": "[COLUMNA OCDS: nombre del proveedor ganador]",
    "monto": "[COLUMNA OCDS: monto adjudicado]",
    "moneda": "[COLUMNA OCDS: moneda del monto adjudicado]",
    "fecha_buena_pro": "[COLUMNA OCDS: fecha de la adjudicación]",
    "categoria": "[COLUMNA OCDS: categoría principal (bienes, servicios u obras)]",
    "clasificacion": "[COLUMNA OCDS: clasificación del ítem]",
    "departamento": "[COLUMNA OCDS: departamento de la entidad]",
    "estado_adjudicacion": "[COLUMNA OCDS: estado de la adjudicación]",
}

# Columnas que se usan si existen; si quedan con marcador, se omiten sin detener el pipeline
OCDS_OPCIONALES = {
    "es_mype": "[COLUMNA OCDS: indicador MYPE del proveedor, si existe]",
    "fecha_contrato": "[COLUMNA OCDS: fecha de firma del contrato, si existe]",
}

# Opciones de lectura del CSV del OCDS (verificar con inspeccionar_ocds.py)
LECTURA_OCDS = {"header": "true", "sep": ",", "encoding": "UTF-8", "multiLine": "true", "escape": '"'}

# Padrón reducido del RUC (SUNAT). Los cinco primeros campos son los que documenta la SUNAT:
# RUC, nombre o razón social, estado, condición de domicilio y ubigeo. Se toman por posición.
LECTURA_SUNAT = {"header": "true", "sep": "|", "encoding": "ISO-8859-1"}
POSICIONES_SUNAT = {"ruc": 0, "nombre": 1, "estado": 2, "condicion": 3, "ubigeo": 4}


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
