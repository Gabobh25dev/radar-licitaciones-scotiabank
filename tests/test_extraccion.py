"""Pruebas del extractor sobre un texto sintético rotulado como fixture (no es un acta real)."""
from pathlib import Path

import jsonschema
import pytest

from src.extraccion.extraer_acta import (construir_evento, convertir_fecha, convertir_monto,
                                         extraer_campos, validar_evento)

FIXTURE = (Path(__file__).parent / "fixtures" / "acta_texto_prueba.txt").read_text(encoding="utf-8")
SHA = "a" * 64


def test_extrae_campos_del_fixture():
    c = extraer_campos(FIXTURE)
    assert c["nomenclatura"] == "AS-SM-1-2026-PRUEBA-1"
    assert c["ruc_ganador"] == "20100047218"
    assert c["monto"] == 1234567.89
    assert c["moneda"] == "PEN"
    assert c["fecha_buena_pro"] == "2026-11-05"
    assert c["item"] == "1"
    assert c["entidad"] == "ENTIDAD DE PRUEBA DEL FIXTURE"
    assert c["razon_social"].startswith("EMPRESA DE PRUEBA")
    assert "SERVICIO DE PRUEBA" in c["descripcion"]


def test_evento_cumple_el_esquema():
    evento = construir_evento(FIXTURE, SHA, "prueba-000001")
    assert evento["estado"] == "extraido"
    validar_evento(evento)


def test_pdf_sin_texto_va_a_revision_manual():
    evento = construir_evento("   ", SHA, "prueba-000002")
    assert evento["estado"] == "revision_manual"
    assert all(evento[c] is None for c in ("ruc_ganador", "monto", "razon_social"))
    validar_evento(evento)


def test_ruc_con_digito_incorrecto_no_se_acepta():
    texto = FIXTURE.replace("20100047218", "20100047219")
    evento = construir_evento(texto, SHA, "prueba-000003")
    assert evento["ruc_ganador"] is None
    assert evento["estado"] == "revision_manual"


def test_esquema_rechaza_campos_extra():
    evento = construir_evento(FIXTURE, SHA, "prueba-000004")
    evento["campo_inventado"] = "x"
    with pytest.raises(jsonschema.ValidationError):
        validar_evento(evento)


@pytest.mark.parametrize("texto,esperado", [
    ("1,234,567.89", 1234567.89), ("1.234.567,89", 1234567.89), ("1 234 567.89", 1234567.89),
    ("45,000.00", 45000.0), ("1234,50", 1234.5),
])
def test_convertir_monto(texto, esperado):
    assert convertir_monto(texto) == esperado


def test_convertir_fecha():
    assert convertir_fecha("5/11/2026") == "2026-11-05"
    assert convertir_fecha("31/02/2026") is None
