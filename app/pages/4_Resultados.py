"""Página 5: ficha del lead y leads de la semana."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # carpeta app/

import pandas as pd
import streamlit as st

import github_api as gh
from componentes import aviso_sin_secretos

st.set_page_config(page_title="Resultados · Radar", page_icon="📋", layout="wide")
st.title("Resultados")

if not gh.configurado():
    aviso_sin_secretos()
    st.stop()

if "request_id" in st.query_params:
    st.session_state["request_id"] = st.query_params["request_id"]
request_id = st.session_state.get("request_id", "")
if request_id:
    resultado = gh.leer_json_lake(f"runs/{request_id}/resultado.json")
    st.subheader(f"Corrida {request_id}")
    if resultado is None:
        st.info("El resultado aparece cuando la corrida termina.")
    elif resultado["estado"] != "lead":
        st.warning(f"Estado: {resultado['estado']}. Motivos: {', '.join(resultado.get('motivos_rechazo') or []) or '—'}")
    else:
        lead = resultado["lead"]
        st.markdown(f"### {lead['empresa']}")
        st.caption(f"{lead.get('entidad') or ''} · {lead.get('nomenclatura') or ''}")
        m = st.columns(4)
        monto = lead.get("monto")
        m[0].metric("Monto adjudicado", f"{lead.get('moneda') or ''} {monto:,.2f}" if monto is not None else "—")
        g = lead.get("garantia_estimada")
        m[1].metric("Garantía estimada (10 %)", f"{g:,.2f}" if g is not None else "—")
        p = lead.get("probabilidad")
        m[2].metric("Prob. de volver a ganar (90 días)", f"{p:.0%}" if p is not None else "sin modelo")
        m[3].metric("Prioridad", lead.get("prioridad", "—"))
        st.markdown(f"**Producto sugerido:** {lead.get('producto_sugerido')}  \n"
                    f"**Rubro:** {lead.get('rubro') or '—'} · **Provincia:** {lead.get('provincia') or '—'}")
        if lead.get("garantia_aplica") is None:
            st.caption("La exigibilidad de la garantía depende del umbral de 50 UIT y del tipo de contrato.")
        if lead.get("historial"):
            st.markdown("**Historial del proveedor (últimos 365 días)**")
            st.json(lead["historial"])
else:
    st.info("Carga un acta o abre una corrida desde el monitor para ver su ficha.")

st.divider()
st.subheader("Leads de la semana")
leads = gh.leer_json_lake("leads/ultimos.json") or []
if not leads:
    st.info("Todavía no hay leads publicados en la rama lake.")
else:
    df = pd.DataFrame(leads)
    f1, f2 = st.columns(2)
    rubros = sorted(df["rubro"].dropna().unique()) if "rubro" in df else []
    provincias = sorted(df["provincia"].dropna().unique()) if "provincia" in df else []
    sel_r = f1.multiselect("Rubro", rubros)
    sel_p = f2.multiselect("Provincia", provincias)
    if sel_r:
        df = df[df["rubro"].isin(sel_r)]
    if sel_p:
        df = df[df["provincia"].isin(sel_p)]
    st.dataframe(df, hide_index=True, width="stretch")

url_ds = st.secrets.get("DATA_STUDIO_URL", "")
if url_ds:
    st.link_button("Abrir el tablero en Data Studio", url_ds)
