"""Validación del RUC peruano y seudonimización de personas naturales (funciones puras, sin Spark).

Dígito verificador (módulo 11): se multiplican los 10 primeros dígitos por los pesos
5, 4, 3, 2, 7, 6, 5, 4, 3, 2; se suma, se toma el residuo entre 11 y
dígito = 11 - residuo (si da 10 → 0; si da 11 → 1).
"""
from __future__ import annotations

import hashlib
import os
import re

PESOS = (5, 4, 3, 2, 7, 6, 5, 4, 3, 2)
PREFIJOS_VALIDOS = ("10", "15", "16", "17", "20")
PREFIJO_PERSONA_NATURAL = "10"
_SOLO_DIGITOS = re.compile(r"^\d{11}$")


def digito_verificador(primeros_diez: str) -> int:
    suma = sum(int(d) * p for d, p in zip(primeros_diez, PESOS))
    dv = 11 - (suma % 11)
    return {10: 0, 11: 1}.get(dv, dv)


def normalizar_ruc(valor) -> str | None:
    """Extrae los 11 dígitos de valores como 'PE-RUC-20100047218' o ' 20100047218 '."""
    if valor is None:
        return None
    m = re.search(r"(\d{11})", str(valor))
    return m.group(1) if m else None


def validar_ruc(ruc) -> bool:
    if ruc is None or not _SOLO_DIGITOS.match(str(ruc)):
        return False
    ruc = str(ruc)
    if ruc[:2] not in PREFIJOS_VALIDOS:
        return False
    return digito_verificador(ruc[:10]) == int(ruc[10])


def es_persona_natural(ruc) -> bool:
    return ruc is not None and str(ruc).startswith(PREFIJO_PERSONA_NATURAL)


def obtener_sal() -> str:
    sal = os.environ.get("RADAR_SAL_RUC", "")
    if not sal:
        raise RuntimeError("Falta la variable de entorno RADAR_SAL_RUC (sal del hash de RUC 10).")
    return sal


def seudonimizar_ruc(ruc: str | None, sal: str | None = None) -> str | None:
    """RUC 10 → SHA-256(sal + ruc) en hexadecimal; cualquier otro RUC se devuelve igual.

    Es el mismo cálculo que sha2(concat(sal, ruc), 256) en Spark, así la unión entre fuentes
    funciona sobre el identificador seudonimizado.
    """
    if ruc is None or not es_persona_natural(ruc):
        return ruc
    sal = sal if sal is not None else obtener_sal()
    return hashlib.sha256((sal + str(ruc)).encode("utf-8")).hexdigest()
