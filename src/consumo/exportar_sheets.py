"""Exporta una corrida a Google Sheets (capa de servicio del tablero de Data Studio).

Hojas: leads (una fila por lead), run_log (una fila por etapa) y kpis (se recalcula completa).
Credenciales: GCP_SA_JSON (clave de la cuenta de servicio, solo con acceso a la hoja) y SHEET_ID.
Si faltan, el script avisa y termina sin error para no detener el pipeline.

Uso: python -m src.consumo.exportar_sheets --request-id <id>
"""
import argparse
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun.run_log import carpeta_corrida  # noqa: E402

ENCABEZADOS = {
    "leads": ["fecha", "request_id", "empresa", "entidad", "nomenclatura", "monto", "moneda", "garantia_estimada",
              "producto_sugerido", "probabilidad", "prioridad", "rubro", "departamento", "provincia"],
    "run_log": ["request_id", "etapa", "inicio", "fin", "filas_entrada", "filas_salida", "estado", "detalle"],
    "kpis": ["indicador", "valor", "formula", "frecuencia", "responsable", "actualizado"],
}


def hoja(libro, nombre):
    import gspread
    try:
        ws = libro.worksheet(nombre)
    except gspread.WorksheetNotFound:
        ws = libro.add_worksheet(title=nombre, rows=1000, cols=len(ENCABEZADOS[nombre]))
    if ws.row_values(1) != ENCABEZADOS[nombre]:
        ws.update([ENCABEZADOS[nombre]], "A1")
    return ws


def calcular_kpis(leads: list[dict], run_log: list[dict]) -> list[list]:
    """KPIs del tablero (definición y fórmula visibles en la misma hoja)."""
    hoy = datetime.now()
    semana = [l for l in leads if l.get("fecha") and
              datetime.fromisoformat(str(l["fecha"])).replace(tzinfo=None) >= hoy - timedelta(days=7)]
    monto_pen = sum(float(l["monto"]) for l in semana if l.get("moneda") == "PEN" and l.get("monto") not in ("", None))
    altas = sum(1 for l in semana if l.get("prioridad") == "alta")
    duraciones = {}
    for f in run_log:
        rid = f["request_id"]
        ini, fin = datetime.fromisoformat(str(f["inicio"])), datetime.fromisoformat(str(f["fin"]))
        a, b = duraciones.get(rid, (ini, fin))
        duraciones[rid] = (min(a, ini), max(b, fin))
    minutos = [(b - a).total_seconds() / 60 for a, b in duraciones.values()]
    corridas_error = {f["request_id"] for f in run_log if f.get("estado") == "error"}
    act = hoy.isoformat(timespec="seconds")
    return [
        ["Leads detectados en los últimos 7 días", len(semana), "conteo de filas de leads con fecha ≥ hoy − 7", "diaria",
         "Ejecutivo de Banca Empresa y Pyme", act],
        ["Monto adjudicado detectado en 7 días (S/)", round(monto_pen, 2), "suma de monto de esos leads en PEN",
         "diaria", "Jefatura comercial", act],
        ["Leads de prioridad alta en 7 días (%)", round(100 * altas / len(semana), 1) if semana else 0,
         "leads alta / leads de la semana × 100", "diaria", "Ejecutivo de Banca Empresa y Pyme", act],
        ["Tiempo medio de detección por acta (min)", round(sum(minutos) / len(minutos), 2) if minutos else "",
         "promedio de (fin de la última etapa − inicio de la primera) por corrida", "por corrida",
         "Coordinación del proyecto", act],
        ["Corridas con error (%)", round(100 * len(corridas_error) / len(duraciones), 1) if duraciones else 0,
         "corridas con alguna etapa en error / corridas × 100", "por corrida", "Ingeniería de datos", act],
    ]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--request-id", required=True)
    a = ap.parse_args()
    clave, sheet_id = os.environ.get("GCP_SA_JSON", ""), os.environ.get("SHEET_ID", "")
    if not clave or not sheet_id:
        print("::warning::Sin GCP_SA_JSON o SHEET_ID: no se exporta a Google Sheets.")
        return
    import gspread
    libro = gspread.service_account_from_dict(json.loads(clave)).open_by_key(sheet_id)

    carpeta = carpeta_corrida(a.request_id)
    resultado = json.loads((carpeta / "resultado.json").read_text(encoding="utf-8"))
    run_log = json.loads((carpeta / "run_log.json").read_text(encoding="utf-8"))

    ws_leads, ws_log, ws_kpis = hoja(libro, "leads"), hoja(libro, "run_log"), hoja(libro, "kpis")
    if resultado["estado"] == "lead":
        l = resultado["lead"]
        ws_leads.append_row([resultado["generado_en"], a.request_id, l["empresa"], l.get("entidad"), l.get("nomenclatura"),
                             l.get("monto"), l.get("moneda"), l.get("garantia_estimada"), l.get("producto_sugerido"),
                             l.get("probabilidad"), l.get("prioridad"), l.get("rubro"), l.get("departamento"),
                             l.get("provincia")], value_input_option="USER_ENTERED")
    ws_log.append_rows([[f.get(k) for k in ENCABEZADOS["run_log"]] for f in run_log], value_input_option="RAW")

    kpis = calcular_kpis(ws_leads.get_all_records(), ws_log.get_all_records())
    ws_kpis.batch_clear(["A2:F100"])
    ws_kpis.update(kpis, "A2")
    print(f"Exportado a Google Sheets: {len(run_log)} filas de run_log y {len(kpis)} KPIs.")


if __name__ == "__main__":
    main()
