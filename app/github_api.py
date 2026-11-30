"""Cliente mínimo de la API REST de GitHub para la app.

La app no ejecuta Spark: sube el acta a la rama `entradas`, lanza el workflow,
consulta el estado de la corrida y lee resultados pequeños de la rama `lake`.
Credenciales en st.secrets: GITHUB_TOKEN (fine-grained, un solo repositorio) y GITHUB_REPO (dueño/nombre).
"""
from __future__ import annotations

import base64
import json

import requests
import streamlit as st

API = "https://api.github.com"
WORKFLOW = "pipeline_acta.yml"
RAMA_ENTRADAS = "entradas"
RAMA_LAKE = "lake"
RAMA_PRINCIPAL = "main"
TIMEOUT = 20


class ErrorGitHub(RuntimeError):
    pass


def _repo() -> str:
    return st.secrets["GITHUB_REPO"]


def _headers(raw: bool = False) -> dict:
    h = {
        "Authorization": f"Bearer {st.secrets['GITHUB_TOKEN']}",
        "X-GitHub-Api-Version": "2022-11-28",
        "Accept": "application/vnd.github.raw+json" if raw else "application/vnd.github+json",
    }
    return h


def _check(r: requests.Response, accion: str) -> requests.Response:
    if r.status_code >= 400:
        raise ErrorGitHub(f"{accion}: HTTP {r.status_code} {r.text[:200]}")
    return r


def configurado() -> bool:
    try:
        return bool(st.secrets.get("GITHUB_TOKEN")) and bool(st.secrets.get("GITHUB_REPO"))
    except Exception:
        return False


def subir_pdf(contenido: bytes, request_id: str) -> str:
    """Guarda el PDF en inbox/<request_id>.pdf de la rama entradas (API de contenidos)."""
    ruta = f"inbox/{request_id}.pdf"
    cuerpo = {
        "message": f"Acta {request_id}",
        "content": base64.b64encode(contenido).decode("ascii"),
        "branch": RAMA_ENTRADAS,
    }
    _check(requests.put(f"{API}/repos/{_repo()}/contents/{ruta}", headers=_headers(), json=cuerpo, timeout=60),
           "Subir el acta")
    return ruta


def lanzar_workflow(request_id: str, pdf_path: str) -> None:
    cuerpo = {"ref": RAMA_PRINCIPAL, "inputs": {"request_id": request_id, "pdf_path": pdf_path}}
    _check(requests.post(f"{API}/repos/{_repo()}/actions/workflows/{WORKFLOW}/dispatches",
                         headers=_headers(), json=cuerpo, timeout=TIMEOUT), "Lanzar el workflow")


def buscar_corrida(request_id: str) -> dict | None:
    """El workflow usa run-name = request_id, así la corrida se identifica sin ambigüedad."""
    r = _check(requests.get(f"{API}/repos/{_repo()}/actions/workflows/{WORKFLOW}/runs",
                            headers=_headers(), params={"event": "workflow_dispatch", "per_page": 30},
                            timeout=TIMEOUT), "Buscar la corrida")
    for corrida in r.json().get("workflow_runs", []):
        if corrida.get("display_title") == request_id or corrida.get("name") == request_id:
            return corrida
    return None


def pasos(run_id: int) -> list[dict]:
    r = _check(requests.get(f"{API}/repos/{_repo()}/actions/runs/{run_id}/jobs",
                            headers=_headers(), timeout=TIMEOUT), "Consultar los jobs")
    salida = []
    for job in r.json().get("jobs", []):
        salida.extend(job.get("steps", []))
    return salida


def ultima_corrida_exitosa() -> dict | None:
    r = _check(requests.get(f"{API}/repos/{_repo()}/actions/workflows/{WORKFLOW}/runs",
                            headers=_headers(), params={"status": "success", "per_page": 1},
                            timeout=TIMEOUT), "Buscar la última corrida exitosa")
    corridas = r.json().get("workflow_runs", [])
    return corridas[0] if corridas else None


def leer_lake(ruta: str) -> bytes | None:
    """Lee un archivo de la rama lake; devuelve None si todavía no existe."""
    r = requests.get(f"{API}/repos/{_repo()}/contents/{ruta}", headers=_headers(raw=True),
                     params={"ref": RAMA_LAKE}, timeout=TIMEOUT)
    if r.status_code == 404:
        return None
    return _check(r, f"Leer {ruta}").content


def leer_json_lake(ruta: str):
    contenido = leer_lake(ruta)
    return json.loads(contenido.decode("utf-8")) if contenido else None


def url_corrida(corrida: dict) -> str:
    return corrida.get("html_url", f"https://github.com/{_repo()}/actions")
