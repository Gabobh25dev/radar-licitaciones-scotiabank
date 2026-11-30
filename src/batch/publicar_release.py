"""Publica (o actualiza) el release gold-vN con los zips de release/, usando la API REST de GitHub.

No necesita la CLI gh: usa un token fine-grained del repositorio con permiso Contents (lectura y
escritura) en la variable de entorno GITHUB_TOKEN. Si el release ya existe, reemplaza los zips
con el mismo nombre y agrega los nuevos (sirve para sumar modelos.zip después).

Uso (VM):
  read -rs GITHUB_TOKEN && export GITHUB_TOKEN
  python -m src.batch.publicar_release --repo gabobh25dev/radar-licitaciones-scotiabank --tag gold-v1
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun import rutas  # noqa: E402

API = "https://api.github.com"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", required=True, help="dueño/repositorio")
    ap.add_argument("--tag", default="gold-v1")
    ap.add_argument("--rama", default="main")
    a = ap.parse_args()
    token = os.environ.get("GITHUB_TOKEN", "")
    if not token:
        raise SystemExit("Falta GITHUB_TOKEN (token fine-grained con Contents: Read and write)")
    h = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
         "X-GitHub-Api-Version": "2022-11-28"}
    zips = sorted(rutas.ruta_local("release").glob("*.zip"))
    if not zips:
        raise SystemExit("No hay zips en release/: corre antes python -m src.batch.empaquetar_gold")

    r = requests.get(f"{API}/repos/{a.repo}/releases/tags/{a.tag}", headers=h, timeout=30)
    if r.status_code == 404:
        r = requests.post(f"{API}/repos/{a.repo}/releases", headers=h, timeout=30, json={
            "tag_name": a.tag, "target_commitish": a.rama, "name": a.tag,
            "body": "Vista batch (perfil de proveedores, padrón SUNAT de servicio y modelos) que descarga la capa de velocidad."})
    r.raise_for_status()
    release = r.json()
    existentes = {x["name"]: x["id"] for x in release.get("assets", [])}
    subida = release["upload_url"].split("{")[0]
    for z in zips:
        if z.name in existentes:
            requests.delete(f"{API}/repos/{a.repo}/releases/assets/{existentes[z.name]}", headers=h,
                            timeout=30).raise_for_status()
        with open(z, "rb") as f:
            up = requests.post(subida, params={"name": z.name}, data=f, timeout=1800,
                               headers={**h, "Content-Type": "application/zip"})
        up.raise_for_status()
        print(f"  subido {z.name}  {z.stat().st_size / 1_000_000:.1f} MB")
    print(f"Release: {release['html_url']}")


if __name__ == "__main__":
    main()
