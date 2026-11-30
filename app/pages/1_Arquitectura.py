"""Página 2: arquitectura Lambda con la tecnología de cada componente."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # carpeta app/

import streamlit as st

st.set_page_config(page_title="Arquitectura · Radar", page_icon="🏗️", layout="wide")
st.title("Arquitectura de la solución")
st.caption("Pasa el cursor por cada componente para leer su función.")

COMPONENTES = {
    # id: (etiqueta, función, grupo)
    "oece": ("OECE · OCDS", "Historia de adjudicaciones; CSV/JSONL de publicación diaria", "fuentes"),
    "sunat": ("SUNAT · Padrón RUC", "Estado, condición y ubigeo de cada contribuyente", "fuentes"),
    "acta": ("Acta de buena pro (PDF)", "Evento nuevo que dispara la capa de velocidad", "fuentes"),
    "hdfs": ("HDFS · bronze", "Originales sin modificar, con SHA-256", "batch"),
    "spark_b": ("Spark · silver", "Limpieza, reglas de calidad y unión por RUC", "batch"),
    "gold": ("Parquet · gold", "Perfil de proveedores, modelo dimensional y modelos MLlib", "batch"),
    "extr": ("Extracción", "pdfplumber + expresiones regulares; valida el RUC", "velocidad"),
    "kafka": ("Kafka (KRaft)", "Tópico adjudicaciones-pdf", "velocidad"),
    "sss": ("Spark Structured Streaming", "availableNow; une con SUNAT y gold y aplica el modelo", "velocidad"),
    "release": ("GitHub Release gold-vN", "Vista batch que descarga la capa de velocidad", "servicio"),
    "lake": ("Rama lake", "runs/<request_id>/: resultado, run_log y muestras", "servicio"),
    "sheets": ("Google Sheets", "Hojas leads, kpis y run_log", "servicio"),
    "app": ("Streamlit", "Carga del acta, monitor y resultados", "consumo"),
    "ds": ("Data Studio", "KPIs y monitoreo de corridas", "consumo"),
}
GRUPOS = {
    "fuentes": "Fuentes",
    "batch": "Capa batch · VM on-premise (HDFS + YARN + Spark 3.5)",
    "velocidad": "Capa de velocidad · GitHub Actions",
    "servicio": "Servicio",
    "consumo": "Consumo",
}
ARISTAS = [("oece", "hdfs"), ("sunat", "hdfs"), ("hdfs", "spark_b"), ("spark_b", "gold"), ("gold", "release"),
           ("app", "acta"), ("acta", "extr"), ("extr", "kafka"), ("kafka", "sss"), ("release", "sss"),
           ("sss", "lake"), ("sss", "sheets"), ("lake", "app"), ("sheets", "ds")]

partes = ['digraph A { rankdir=LR; bgcolor=transparent; compound=true; fontname="Helvetica";',
          'node [shape=box, style="rounded,filled", fillcolor="#FFFFFF", color="#6B7280", fontname="Helvetica", fontsize=11];',
          'edge [color="#6B7280"];']
for g, titulo in GRUPOS.items():
    partes.append(f'subgraph cluster_{g} {{ label="{titulo}"; style="rounded,filled"; fillcolor="#F3F5F8"; color="#C4CAD3"; fontsize=12;')
    for k, (etq, fn, grupo) in COMPONENTES.items():
        if grupo == g:
            relleno = "#E3EEFB" if k == "sss" else "#FFFFFF"
            partes.append(f'{k} [label="{etq}", tooltip="{fn}", fillcolor="{relleno}"];')
    partes.append("}")
partes += [f"{a} -> {b};" for a, b in ARISTAS]
partes.append("}")
st.graphviz_chart("\n".join(partes), width="stretch")

st.markdown(
    """
**Contratos entre capas.** `schemas/evento_adjudicacion.schema.json` (extracción → procesamiento),
`config/rutas.yaml` (raíz HDFS en la VM o carpeta local en Actions) y Parquet con Snappy entre zonas.
Si Kafka no arranca, el consumidor lee el mismo evento desde una carpeta de archivos JSON.
"""
)
