"""Pruebas del contrato de rutas: el mismo código cambia de almacenamiento solo con el perfil."""
from src.comun import rutas


def test_perfil_hdfs(monkeypatch):
    monkeypatch.setenv("RADAR_PERFIL", "hdfs")
    assert rutas.ruta("ocds") == "hdfs://localhost:9000/radar/silver/ocds"
    assert rutas.ruta("runs", "acta-1") == "hdfs://localhost:9000/radar/runs/acta-1"


def test_perfil_local(monkeypatch):
    monkeypatch.setenv("RADAR_PERFIL", "local")
    r = rutas.ruta("ocds")
    assert r.endswith("lake/silver/ocds") and "://" not in r


def test_escalabilidad_fuera_de_silver_y_gold(monkeypatch):
    monkeypatch.setenv("RADAR_PERFIL", "hdfs")
    r = rutas.ruta("escalabilidad")
    assert "/silver" not in r and "/gold" not in r


def test_perfil_inexistente(monkeypatch):
    monkeypatch.setenv("RADAR_PERFIL", "nube_inexistente")
    try:
        rutas.perfil()
        assert False
    except ValueError:
        pass
