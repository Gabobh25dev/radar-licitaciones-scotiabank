"""Pruebas del validador de RUC y de la seudonimización.

Los RUC 20 usados son de bancos con RUC público; el RUC 10 es un número de prueba
construido con el algoritmo (no pertenece a una persona identificada).
"""
import hashlib

import pytest

from src.calidad.ruc import (digito_verificador, es_persona_natural, normalizar_ruc,
                             seudonimizar_ruc, validar_ruc)

RUC_PRUEBA_10 = "10123456781"  # FIXTURE: construido con el algoritmo de dígito verificador


@pytest.mark.parametrize("ruc", ["20100047218", "20100130204", RUC_PRUEBA_10])
def test_ruc_valido(ruc):
    assert validar_ruc(ruc)


@pytest.mark.parametrize("ruc", ["20100047219", "2010004721", "201000472180", "30100047218", "ABCDEFGHIJK", None, ""])
def test_ruc_invalido(ruc):
    assert not validar_ruc(ruc)


def test_digito_verificador_casos_borde():
    # 11 - residuo = 10 → 0 y 11 → 1, según la regla del módulo 11
    for primeros in ("1012345678", "2010004721", "2010013020"):
        assert 0 <= digito_verificador(primeros) <= 9


def test_normalizar_ruc_desde_ocds():
    assert normalizar_ruc("PE-RUC-20100047218") == "20100047218"
    assert normalizar_ruc(" 20100047218 ") == "20100047218"
    assert normalizar_ruc("sin ruc") is None


def test_seudonimizacion_solo_persona_natural():
    sal = "sal-de-prueba"
    assert es_persona_natural(RUC_PRUEBA_10)
    assert seudonimizar_ruc("20100047218", sal) == "20100047218"
    esperado = hashlib.sha256((sal + RUC_PRUEBA_10).encode()).hexdigest()
    assert seudonimizar_ruc(RUC_PRUEBA_10, sal) == esperado
    assert seudonimizar_ruc(RUC_PRUEBA_10, sal) == seudonimizar_ruc(RUC_PRUEBA_10, sal)
    assert seudonimizar_ruc(RUC_PRUEBA_10, "otra-sal") != esperado


def test_seudonimizacion_exige_sal(monkeypatch):
    monkeypatch.delenv("RADAR_SAL_RUC", raising=False)
    with pytest.raises(RuntimeError):
        seudonimizar_ruc(RUC_PRUEBA_10)
