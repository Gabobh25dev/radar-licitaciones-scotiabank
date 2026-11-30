"""Página 3: carga del acta y lanzamiento del pipeline."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # carpeta app/

import hashlib
import io
import uuid
from datetime import datetime, timedelta, timezone

import streamlit as st

import github_api as gh
from componentes import aviso_sin_secretos

MAX_BYTES = 10 * 1024 * 1024
LIMA = timezone(timedelta(hours=-5))

st.set_page_config(page_title="Cargar acta · Radar", page_icon="📄", layout="wide")
st.title("Cargar acta de otorgamiento de la buena pro")
st.caption("PDF descargado del SEACE, hasta 10 MB. El archivo se guarda con un nombre generado, no con el original.")

if not gh.configurado():
    aviso_sin_secretos()
    st.stop()

archivo = st.file_uploader("Arrastra el acta aquí", type=["pdf"], accept_multiple_files=False)
if archivo is None:
    st.stop()

contenido = archivo.getvalue()
if not contenido.startswith(b"%PDF"):
    st.error("El archivo no es un PDF válido (no empieza con la firma %PDF).")
    st.stop()
if len(contenido) > MAX_BYTES:
    st.error("El archivo supera los 10 MB.")
    st.stop()

sha = hashlib.sha256(contenido).hexdigest()
col_prev, col_datos = st.columns([3, 2])
with col_prev:
    try:
        import pypdfium2 as pdfium
        pdf = pdfium.PdfDocument(io.BytesIO(contenido))
        imagen = pdf[0].render(scale=1.3).to_pil()
        st.image(imagen, caption=f"Primera página de {len(pdf)}", width="stretch")
    except Exception as e:  # la vista previa no detiene la carga
        st.info(f"No se pudo generar la vista previa: {e}")
with col_datos:
    st.metric("Tamaño", f"{len(contenido) / 1024:.0f} KB")
    st.text_input("SHA-256", sha, disabled=True)

    if st.button("Procesar", type="primary", width="stretch"):
        request_id = f"acta-{datetime.now(LIMA):%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:6]}"
        try:
            with st.spinner("Subiendo el acta a la rama entradas…"):
                ruta = gh.subir_pdf(contenido, request_id)
            with st.spinner("Lanzando el workflow…"):
                gh.lanzar_workflow(request_id, ruta)
        except gh.ErrorGitHub as e:
            st.error(str(e))
            st.stop()
        st.session_state["request_id"] = request_id
        st.success(f"Corrida lanzada: {request_id}")
        st.switch_page("pages/3_Monitor_del_pipeline.py")
