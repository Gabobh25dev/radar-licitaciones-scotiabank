"""Lectura del contrato de rutas (config/rutas.yaml).

Todos los scripts del proyecto obtienen sus rutas con estas funciones. El perfil
activo se elige con la variable de entorno RADAR_PERFIL (hdfs o local).
"""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import yaml

RAIZ_REPO = Path(__file__).resolve().parents[2]
ARCHIVO_CONFIG = RAIZ_REPO / "config" / "rutas.yaml"


@lru_cache(maxsize=1)
def cargar_config() -> dict:
    with open(ARCHIVO_CONFIG, encoding="utf-8") as f:
        return yaml.safe_load(f)


def perfil() -> str:
    cfg = cargar_config()
    nombre = os.environ.get("RADAR_PERFIL", cfg["perfil_por_defecto"])
    if nombre not in cfg["perfiles"]:
        raise ValueError(f"Perfil '{nombre}' no existe en config/rutas.yaml: {list(cfg['perfiles'])}")
    return nombre


def es_remoto(ruta: str) -> bool:
    return "://" in ruta


def raiz() -> str:
    """Raíz del lago para el perfil activo. Las rutas locales se vuelven absolutas."""
    valor = cargar_config()["perfiles"][perfil()]["raiz"]
    if es_remoto(valor):
        return valor.rstrip("/")
    ruta = Path(valor)
    return str(ruta if ruta.is_absolute() else RAIZ_REPO / ruta)


def ruta(tabla: str, *subpartes: str) -> str:
    """Ruta completa de una tabla del lago, por ejemplo ruta('ocds') o ruta('runs', request_id)."""
    tablas = cargar_config()["tablas"]
    if tabla not in tablas:
        raise KeyError(f"La tabla '{tabla}' no está en config/rutas.yaml")
    partes = [raiz(), tablas[tabla], *subpartes]
    return "/".join(p.strip("/") if i else p.rstrip("/") for i, p in enumerate(partes))


def ruta_local(nombre: str, *subpartes: str) -> Path:
    """Carpetas que siempre están dentro del repositorio (evidencias, metadatos, release)."""
    base = RAIZ_REPO / cargar_config()["locales"][nombre]
    return base.joinpath(*subpartes)


def streaming(clave: str) -> str:
    valor = cargar_config()["streaming"][clave]
    if clave in ("entrada_archivos", "checkpoint") and not es_remoto(raiz()):
        return str(Path(raiz()) / valor)
    return valor


def negocio(clave: str):
    return cargar_config()["negocio"].get(clave)


if __name__ == "__main__":
    print(f"Perfil activo: {perfil()}")
    print(f"Raíz: {raiz()}")
    for nombre in cargar_config()["tablas"]:
        print(f"  {nombre:22s} {ruta(nombre)}")
