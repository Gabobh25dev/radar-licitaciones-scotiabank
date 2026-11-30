"""Etapa «8 Publicación»: copia runs/<request_id>/ a la rama lake y actualiza leads/ultimos.json.

No publica el PDF ni los archivos intermedios (staging/): solo JSON pequeños que lee la app.
Uso: python -m src.streaming.publicar_lake --request-id <id> --destino /tmp/lake
"""
import argparse
import json
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun.run_log import ahora, carpeta_corrida, registrar_etapa  # noqa: E402

MAX_LEADS = 200
EXCLUIR = shutil.ignore_patterns("*.pdf", "staging", "*.parquet", "*.crc")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--request-id", required=True)
    ap.add_argument("--destino", required=True, type=Path, help="carpeta de trabajo de la rama lake")
    a = ap.parse_args()
    inicio = ahora()
    origen = carpeta_corrida(a.request_id)
    resultado = json.loads((origen / "resultado.json").read_text(encoding="utf-8"))
    registrar_etapa(a.request_id, "8 Publicación", inicio, None, 1, 1, "ok", "rama lake: runs/<request_id>/")

    destino_run = a.destino / "runs" / a.request_id
    if destino_run.exists():
        shutil.rmtree(destino_run)
    shutil.copytree(origen, destino_run, ignore=EXCLUIR)

    archivo_leads = a.destino / "leads" / "ultimos.json"
    archivo_leads.parent.mkdir(parents=True, exist_ok=True)
    leads = json.loads(archivo_leads.read_text(encoding="utf-8")) if archivo_leads.exists() else []
    if resultado["estado"] == "lead":
        lead = resultado["lead"]
        leads.append({"fecha": resultado["generado_en"], "request_id": a.request_id, "empresa": lead["empresa"],
                      "entidad": lead.get("entidad"), "monto": lead.get("monto"), "moneda": lead.get("moneda"),
                      "producto_sugerido": lead.get("producto_sugerido"), "prioridad": lead.get("prioridad"),
                      "probabilidad": lead.get("probabilidad"), "rubro": lead.get("rubro"),
                      "provincia": lead.get("provincia")})
    archivo_leads.write_text(json.dumps(leads[-MAX_LEADS:], ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Publicado en {destino_run}")


if __name__ == "__main__":
    main()
