"""Descarga de una fuente a la zona bronze, con SHA-256 y sin desactivar TLS.

Uso:
  python -m src.batch.descargar --fuente ocds --anio 2025 --url "<URL del portal del OECE>"
  python -m src.batch.descargar --fuente sunat --url "<URL del padrón reducido>"
  # si el portal no permite la descarga por script, se baja con el navegador y se registra:
  python -m src.batch.descargar --fuente sunat --archivo ~/Descargas/padron_reducido_ruc.zip --url "<URL>"

Bronze: <raiz>/bronze/ocds/anio=AAAA/<archivo> y <raiz>/bronze/sunat/fecha=AAAA-MM-DD/<archivo>.
El original nunca se sobrescribe. Cada descarga se registra en metadatos/descargas.csv;
src/batch/volumen_fuentes.py la cruza con los conteos de bronze y escribe metadatos/ficha_procedencia.csv.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import shutil
import subprocess
import time
import zipfile
from datetime import date
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun import rutas  # noqa: E402
from src.comun.run_log import ahora, registrar_batch  # noqa: E402

CARPETA_LOCAL = Path("data")


def nombre_desde_url(url: str, fuente: str) -> str:
    """Usa el parámetro name= si existe (p. ej. .../download?name=2025.jsonl.gz) o el último tramo de la ruta."""
    from urllib.parse import parse_qs, urlparse
    u = urlparse(url)
    nombre = parse_qs(u.query).get("name", [""])[0] or u.path.rstrip("/").split("/")[-1]
    return Path(nombre).name or f"{fuente}.dat"


def descargar(url: str, destino: Path) -> None:
    import requests
    with requests.get(url, stream=True, timeout=300, headers={"User-Agent": "radar-licitaciones/1.0"}) as r:  # verify=True por defecto: no se desactiva TLS
        r.raise_for_status()
        with open(destino, "wb") as f:
            for bloque in r.iter_content(1 << 20):
                f.write(bloque)


def sha256(ruta: Path) -> str:
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


def a_bronze(local: Path, carpeta_bronze: str) -> str:
    destino = f"{carpeta_bronze}/{local.name}"
    if rutas.es_remoto(carpeta_bronze):
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", carpeta_bronze], check=True)
        existe = subprocess.run(["hdfs", "dfs", "-test", "-e", destino]).returncode == 0
        if existe:
            print(f"Ya existe {destino}; no se sobrescribe.")
        else:
            subprocess.run(["hdfs", "dfs", "-put", str(local), destino], check=True)
    else:
        Path(carpeta_bronze).mkdir(parents=True, exist_ok=True)
        if Path(destino).exists():
            print(f"Ya existe {destino}; no se sobrescribe.")
        else:
            shutil.copy2(local, destino)
    return destino


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fuente", required=True, choices=["ocds", "sunat"])
    ap.add_argument("--url", required=True, help="URL de origen (se registra aunque se use --archivo)")
    ap.add_argument("--anio", type=int, help="año del archivo OCDS")
    ap.add_argument("--archivo", type=Path, help="archivo ya descargado con el navegador")
    a = ap.parse_args()
    if a.fuente == "ocds" and not a.anio:
        ap.error("--anio es obligatorio para el OCDS")

    inicio, t0 = ahora(), time.perf_counter()
    carpeta = CARPETA_LOCAL / a.fuente
    carpeta.mkdir(parents=True, exist_ok=True)
    if a.archivo:
        local = carpeta / a.archivo.name
        if not local.exists():
            shutil.copy2(a.archivo, local)
        via = "navegador"
    else:
        local = carpeta / nombre_desde_url(a.url, a.fuente)
        descargar(a.url, local)
        via = "script (requests, TLS verificado)"

    huella = sha256(local)
    archivos = [local]
    if zipfile.is_zipfile(local):
        with zipfile.ZipFile(local) as z:
            z.extractall(carpeta)
            archivos = [carpeta / n for n in z.namelist() if not n.endswith("/")]

    tabla = "ocds_crudo" if a.fuente == "ocds" else "sunat_crudo"
    particion = f"anio={a.anio}" if a.fuente == "ocds" else f"fecha={date.today().isoformat()}"
    destinos = [a_bronze(f, rutas.ruta(tabla, particion)) for f in archivos]

    registro = rutas.ruta_local("metadatos", "descargas.csv")
    nuevo = not registro.exists()
    with open(registro, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(["fecha_obtencion", "fuente", "url", "via", "archivo", "bytes", "sha256", "destinos_bronze"])
        w.writerow([ahora(), a.fuente, a.url, via, local.name, local.stat().st_size, huella, ";".join(destinos)])
    registrar_batch(f"descargar_{a.fuente}", inicio, ahora(), time.perf_counter() - t0, None, len(destinos), "ok",
                    f"sha256={huella[:16]}")
    print(f"{local.name}  {local.stat().st_size} bytes  sha256={huella}")
    for d in destinos:
        print(f"  → {d}")


if __name__ == "__main__":
    main()
