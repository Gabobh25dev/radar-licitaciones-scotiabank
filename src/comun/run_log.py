"""Registro de ejecuciones.

- Capa batch: cada script agrega una fila a evidencias/batch_run_log.csv.
- Capa de velocidad: cada etapa del workflow agrega una fila a
  <raiz>/runs/<request_id>/run_log.json, que se publica en la rama lake.

Uso por línea de comandos (para steps del workflow escritos en bash):
  python -m src.comun.run_log --request-id ID --etapa "8 Publicación" \
      --inicio 2026-11-26T10:00:00-05:00 --entrada 1 --salida 1 --estado ok
"""
from __future__ import annotations

import argparse
import csv
import json
import time
import traceback
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.comun import rutas

LIMA = timezone(timedelta(hours=-5))
COLUMNAS_BATCH = ["script", "perfil", "inicio", "fin", "segundos", "filas_entrada", "filas_salida", "estado", "detalle"]


def ahora() -> str:
    return datetime.now(LIMA).isoformat(timespec="seconds")


# ---------------- capa batch ----------------
def registrar_batch(script: str, inicio: str, fin: str, segundos: float, filas_entrada, filas_salida,
                    estado: str, detalle: str = "") -> None:
    archivo = rutas.ruta_local("evidencias", "batch_run_log.csv")
    archivo.parent.mkdir(parents=True, exist_ok=True)
    nuevo = not archivo.exists()
    with open(archivo, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(COLUMNAS_BATCH)
        w.writerow([script, rutas.perfil(), inicio, fin, f"{segundos:.2f}", filas_entrada, filas_salida, estado, detalle])


class _Conteo:
    def __init__(self):
        self.entrada = None
        self.salida = None
        self.detalle = ""


@contextmanager
def corrida_batch(script: str):
    """Mide la duración de un script y deja su fila en batch_run_log.csv, también si falla."""
    c = _Conteo()
    inicio, t0 = ahora(), time.perf_counter()
    try:
        yield c
    except Exception as e:
        registrar_batch(script, inicio, ahora(), time.perf_counter() - t0, c.entrada, c.salida, "error",
                        f"{type(e).__name__}: {e}"[:300])
        raise
    registrar_batch(script, inicio, ahora(), time.perf_counter() - t0, c.entrada, c.salida, "ok", c.detalle)


# ---------------- capa de velocidad ----------------
def carpeta_corrida(request_id: str) -> Path:
    destino = rutas.ruta("runs", request_id)
    if rutas.es_remoto(destino):
        raise RuntimeError("La capa de velocidad usa el perfil local (RADAR_PERFIL=local).")
    p = Path(destino)
    p.mkdir(parents=True, exist_ok=True)
    return p


def registrar_etapa(request_id: str, etapa: str, inicio: str, fin: str | None, filas_entrada, filas_salida,
                    estado: str, detalle: str = "") -> None:
    archivo = carpeta_corrida(request_id) / "run_log.json"
    filas = json.loads(archivo.read_text(encoding="utf-8")) if archivo.exists() else []
    filas.append({
        "request_id": request_id, "etapa": etapa, "inicio": inicio, "fin": fin or ahora(),
        "filas_entrada": filas_entrada, "filas_salida": filas_salida, "estado": estado, "detalle": detalle,
    })
    archivo.write_text(json.dumps(filas, ensure_ascii=False, indent=2), encoding="utf-8")


@contextmanager
def etapa(request_id: str, nombre: str):
    """Envuelve una etapa del pipeline de velocidad y registra su fila en run_log.json."""
    c = _Conteo()
    inicio = ahora()
    try:
        yield c
    except Exception as e:
        registrar_etapa(request_id, nombre, inicio, None, c.entrada, c.salida, "error",
                        f"{type(e).__name__}: {e}"[:300])
        traceback.print_exc()
        raise
    registrar_etapa(request_id, nombre, inicio, None, c.entrada, c.salida, "ok", c.detalle)


def _main():
    ap = argparse.ArgumentParser(description="Agrega una fila al run_log de una corrida")
    ap.add_argument("--request-id", required=True)
    ap.add_argument("--etapa", required=True)
    ap.add_argument("--inicio", required=True)
    ap.add_argument("--entrada", type=int)
    ap.add_argument("--salida", type=int)
    ap.add_argument("--estado", default="ok", choices=["ok", "error", "omitida"])
    ap.add_argument("--detalle", default="")
    a = ap.parse_args()
    registrar_etapa(a.request_id, a.etapa, a.inicio, None, a.entrada, a.salida, a.estado, a.detalle)


if __name__ == "__main__":
    _main()
