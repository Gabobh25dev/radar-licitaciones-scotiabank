"""Radar de adjudicaciones públicas · página de inicio."""
from pathlib import Path

import pandas as pd
import streamlit as st

from componentes import RAIZ_REPO

st.set_page_config(page_title="Radar de adjudicaciones", page_icon="📡", layout="wide")

st.title("Radar de adjudicaciones públicas")
st.caption("Proyecto académico · Big Data y Analítica de Datos · UPAO 2026-20 · Grupo 6")

st.markdown(
    """
**Problema.** Cuando una empresa de La Libertad gana una contratación pública, tiene pocos días hábiles
para presentar una garantía de fiel cumplimiento del 10 % del contrato. El banco que se entera primero
puede ofrecerle la carta fianza o el capital de trabajo; el que se entera tarde llega cuando la garantía
ya se emitió en otro banco.

**Qué hace el radar.** Lee el acta de otorgamiento de la buena pro, la cruza con el historial de
adjudicaciones del OECE y con el padrón de la SUNAT, estima la probabilidad de que el proveedor vuelva
a ganar en 90 días y entrega al ejecutivo de Banca Empresa y Pyme un lead con producto sugerido y prioridad.
"""
)

c1, c2, c3 = st.columns(3)
c1.markdown("**OECE · OCDS**  \nAdjudicaciones y contratos, publicación diaria")
c2.markdown("**SUNAT · Padrón reducido del RUC**  \nEstado, condición y ubigeo del contribuyente")
c3.markdown("**Acta de buena pro (PDF)**  \nDocumento público del SEACE")

st.subheader("Volumen procesado en la capa batch")
archivo = RAIZ_REPO / "evidencias" / "volumen_fuentes.csv"
if archivo.exists():
    vol = pd.read_csv(archivo)
    st.dataframe(vol, hide_index=True, width="stretch")
    if {"filas", "megabytes"}.issubset(vol.columns):
        m1, m2 = st.columns(2)
        m1.metric("Registros", f"{int(vol['filas'].sum()):,}".replace(",", " "))
        m2.metric("Tamaño en disco", f"{vol['megabytes'].sum():,.1f} MB")
else:
    st.info("Las cifras aparecen cuando la capa batch genera evidencias/volumen_fuentes.csv.")

st.divider()
st.page_link("pages/2_Cargar_acta.py", label="Cargar un acta", icon="📄")
st.page_link("pages/3_Monitor_del_pipeline.py", label="Ver el monitor del pipeline", icon="🛰️")
