"""Piezas compartidas por las páginas de la app: etapas del pipeline y dibujo con graphviz."""
from __future__ import annotations

from pathlib import Path

import streamlit as st

RAIZ_REPO = Path(__file__).resolve().parents[1]

# Los nombres coinciden con los steps de .github/workflows/pipeline_acta.yml
ETAPAS = [
    ("1 Ingreso", "PDF validado, SHA-256 y copia en bronze"),
    ("2 Extracción", "pdfplumber + regex → evento JSON"),
    ("3 Limpieza", "Kafka → Structured Streaming → silver"),
    ("4 Procesamiento", "Unión con SUNAT y perfil gold; reglas de calidad"),
    ("5 Almacenamiento", "Parquet Snappy en silver"),
    ("6 Análisis", "Modelo: probabilidad de volver a ganar"),
    ("7 Resultados", "Lead en gold y filas en Google Sheets"),
    ("8 Publicación", "Rama lake: runs/<request_id>/"),
]

COLORES = {
    "en_cola": ("#E5E7EB", "#374151"),
    "en_curso": ("#FDE68A", "#78350F"),
    "completada": ("#BBF7D0", "#14532D"),
    "fallida": ("#FECACA", "#7F1D1D"),
    "omitida": ("#F3F4F6", "#6B7280"),
}
ETIQUETA = {"en_cola": "en cola", "en_curso": "en curso", "completada": "completada",
            "fallida": "fallida", "omitida": "omitida"}


def estado_paso(paso: dict | None) -> str:
    if not paso:
        return "en_cola"
    if paso.get("status") == "in_progress":
        return "en_curso"
    if paso.get("status") == "completed":
        conclusion = paso.get("conclusion")
        if conclusion == "success":
            return "completada"
        if conclusion == "skipped":
            return "omitida"
        return "fallida"
    return "en_cola"


def estados_desde_pasos(pasos: list[dict]) -> dict[str, dict]:
    por_nombre = {p.get("name"): p for p in pasos}
    return {nombre: por_nombre.get(nombre) for nombre, _ in ETAPAS}


def dot_pipeline(estados: dict[str, str]) -> str:
    nodos, aristas = [], []
    for i, (nombre, desc) in enumerate(ETAPAS):
        est = estados.get(nombre, "en_cola")
        fondo, texto = COLORES[est]
        etiqueta = f"{nombre}\\n{ETIQUETA[est]}"
        nodos.append(f'e{i} [label="{etiqueta}", tooltip="{desc}", fillcolor="{fondo}", fontcolor="{texto}"];')
        if i:
            aristas.append(f"e{i-1} -> e{i};")
    return ("digraph G { rankdir=LR; bgcolor=transparent; "
            'node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=11, color="#6B7280"]; '
            'edge [color="#6B7280"]; ' + " ".join(nodos) + " " + " ".join(aristas) + " }")


def aviso_sin_secretos():
    st.warning("La app no tiene configurados GITHUB_TOKEN y GITHUB_REPO en st.secrets. "
               "Revisa la sección «Configuración de secretos» del README.")
