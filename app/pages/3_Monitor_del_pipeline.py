"""Página 4: monitor del pipeline en vivo (consulta la API de GitHub Actions cada 3 s)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # carpeta app/

from datetime import datetime

import pandas as pd
import streamlit as st

import github_api as gh
from componentes import ETAPAS, aviso_sin_secretos, dot_pipeline, estado_paso, estados_desde_pasos

st.set_page_config(page_title="Monitor · Radar", page_icon="🛰️", layout="wide")
st.title("Monitor del pipeline")

if not gh.configurado():
    aviso_sin_secretos()
    st.stop()

if "request_id" in st.query_params:
    st.session_state["request_id"] = st.query_params["request_id"]

c1, c2 = st.columns([3, 1])
with c2:
    if st.button("Ver última corrida exitosa", width="stretch"):
        ultima = gh.ultima_corrida_exitosa()
        if ultima:
            st.session_state["request_id"] = ultima.get("display_title")
        else:
            st.info("Todavía no hay corridas exitosas.")
with c1:
    request_id = st.text_input("request_id de la corrida", st.session_state.get("request_id", ""))
    if request_id:
        st.session_state["request_id"] = request_id

if not request_id:
    st.info("Carga un acta o usa «Ver última corrida exitosa».")
    st.stop()


def _duracion(paso: dict | None) -> str:
    if not paso or not paso.get("started_at"):
        return ""
    ini = datetime.fromisoformat(paso["started_at"].replace("Z", "+00:00"))
    fin_txt = paso.get("completed_at")
    if not fin_txt:
        return "en curso"
    fin = datetime.fromisoformat(fin_txt.replace("Z", "+00:00"))
    return f"{(fin - ini).total_seconds():.0f} s"


@st.fragment(run_every="3s")
def monitor():
    corrida = gh.buscar_corrida(request_id)
    if corrida is None:
        st.info("La corrida todavía no aparece en GitHub Actions (suele tardar unos segundos).")
        return
    pasos = estados_desde_pasos(gh.pasos(corrida["id"]))
    estados = {n: estado_paso(p) for n, p in pasos.items()}
    st.graphviz_chart(dot_pipeline(estados), width="stretch")

    run_log = gh.leer_json_lake(f"runs/{request_id}/run_log.json") or []
    conteos = {f["etapa"]: f for f in run_log}
    tabla = pd.DataFrame([{
        "Etapa": n,
        "Estado": estados[n].replace("_", " "),
        "Duración": _duracion(pasos[n]),
        "Registros de entrada": conteos.get(n, {}).get("filas_entrada"),
        "Registros de salida": conteos.get(n, {}).get("filas_salida"),
    } for n, _ in ETAPAS])
    st.dataframe(tabla, hide_index=True, width="stretch")
    st.link_button("Abrir la corrida y sus logs en GitHub Actions", gh.url_corrida(corrida))
    st.session_state["corrida_terminada"] = corrida.get("status") == "completed"
    st.session_state["conclusion"] = corrida.get("conclusion")


monitor()

st.subheader("Detalle por etapa")
if not st.session_state.get("corrida_terminada"):
    st.caption("El detalle de cada etapa aparece cuando termina la corrida y se publica en la rama lake.")
    st.stop()

base = f"runs/{request_id}"
with st.expander("1 Ingreso · PDF en bronze"):
    st.json(gh.leer_json_lake(f"{base}/ingreso.json") or {})
with st.expander("2 Extracción · evento JSON"):
    st.json(gh.leer_json_lake(f"{base}/evento.json") or {})
with st.expander("3 Limpieza · mensaje en Kafka y fila silver"):
    st.json(gh.leer_json_lake(f"{base}/kafka.json") or {"fuente": "archivos (plan B)"})
    st.dataframe(pd.DataFrame(gh.leer_json_lake(f"{base}/muestras/silver.json") or []), width="stretch")
with st.expander("4 Procesamiento · unión con SUNAT y reglas de calidad"):
    st.dataframe(pd.DataFrame(gh.leer_json_lake(f"{base}/muestras/enriquecido.json") or []), width="stretch")
    st.json(gh.leer_json_lake(f"{base}/calidad.json") or {})
with st.expander("6 y 7 · lead en gold"):
    st.json(gh.leer_json_lake(f"{base}/resultado.json") or {})
st.page_link("pages/4_Resultados.py", label="Ver la ficha del lead", icon="📋")
