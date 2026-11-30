"""Lista actas reales de otorgamiento de la buena pro para probar la capa de velocidad.

Lee un archivo OCDS (JSON Lines con gzip) ya descargado y devuelve las adjudicaciones de entidades
de un departamento con su enlace oficial del SEACE a «Documentos de Otorgamiento de Buena Pro»
(documentType = awardNotice; es un ZIP que contiene el acta en PDF) y los valores que publica el
OCDS para esa adjudicación. El CSV de salida sirve también como --esperado de evaluar_extraccion.py:
al descargar un acta se guarda con el nombre de la columna «archivo».

Uso:
  python -m src.extraccion.candidatas_actas --ocds data/ocds/2026.jsonl.gz --desde 2026-09-01 \
      --salida metadatos/actas_candidatas.csv
  # además baja los ZIP del SEACE (TLS verificado), extrae el PDF del acta, lo pasa por el extractor y
  # deja en data/actas/ los PDF útiles y data/actas/esperado.csv para evaluar_extraccion.py:
  python -m src.extraccion.candidatas_actas --ocds data/ocds/2026.jsonl.gz --salida metadatos/actas_candidatas.csv \
      --descargar 15 --carpeta data/actas
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import re
from pathlib import Path

COLUMNAS = ["archivo", "nomenclatura", "ruc_ganador", "monto", "fecha_buena_pro", "moneda", "entidad",
            "proveedor", "metodo", "fecha_documento", "url_documentos_buena_pro"]


def candidatas(ruta: Path, departamento: str, desde: str, solo_ruc_empresa: bool):
    with gzip.open(ruta, "rt", encoding="utf-8") as f:
        for linea in f:
            r = json.loads(linea)
            buyer = next((p for p in r.get("parties", []) if "buyer" in (p.get("roles") or [])), {})
            if ((buyer.get("address") or {}).get("department") or "").upper() != departamento:
                continue
            tender = r.get("tender") or {}
            docs = [d for d in tender.get("documents") or [] if d.get("documentType") == "awardNotice" and d.get("url")]
            if not docs:
                continue
            doc = max(docs, key=lambda d: d.get("datePublished") or "")
            for a in r.get("awards") or []:
                fecha = (a.get("date") or "")[:10]
                if fecha < desde:
                    continue
                for s in a.get("suppliers") or []:
                    m = re.fullmatch(r"PE-RUC-(\d{11})", s.get("id") or "")
                    if not m or (solo_ruc_empresa and not m.group(1).startswith("20")):
                        continue
                    nomen = tender.get("title") or ""
                    yield {
                        "archivo": re.sub(r"[^A-Za-z0-9_-]+", "_", f"{nomen}_{a.get('id')}").strip("_") + ".pdf",
                        "nomenclatura": nomen, "ruc_ganador": m.group(1),
                        "monto": (a.get("value") or {}).get("amount"), "fecha_buena_pro": fecha,
                        "moneda": (a.get("value") or {}).get("currency"), "entidad": (r.get("buyer") or {}).get("name"),
                        "proveedor": s.get("name"), "metodo": tender.get("procurementMethodDetails"),
                        "fecha_documento": (doc.get("datePublished") or "")[:10],
                        "url_documentos_buena_pro": doc["url"],
                    }


def bajar_pdf(url: str, destino: Path, zips: Path) -> str:
    """Devuelve 'ok' o el motivo por el que no hay PDF. Nunca desactiva TLS."""
    import io
    import zipfile

    import requests
    r = requests.get(url, timeout=120, headers={"User-Agent": "Mozilla/5.0 (radar-licitaciones academico)"})
    if r.status_code != 200:
        return f"HTTP {r.status_code}"
    datos = r.content
    if datos.startswith(b"%PDF"):
        destino.write_bytes(datos)
        return "ok"
    if not datos.startswith(b"PK"):
        return "respuesta no es PDF ni ZIP: " + datos[:80].decode("latin-1", "replace")
    (zips / (destino.stem + ".zip")).write_bytes(datos)
    with zipfile.ZipFile(io.BytesIO(datos)) as z:
        pdfs = [n for n in z.namelist() if n.lower().endswith(".pdf")]
        if not pdfs:
            return "ZIP sin PDF: " + ", ".join(z.namelist())[:120]
        acta = [n for n in pdfs if re.search(r"acta|buena|otorg", n, re.IGNORECASE)] or pdfs
        destino.write_bytes(z.read(max(acta, key=lambda n: z.getinfo(n).file_size)))
    return "ok"


def descargar_y_probar(filas: list[dict], n: int, carpeta: Path) -> None:
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from src.extraccion.extraer_acta import construir_evento, leer_texto, sha256_archivo
    zips = carpeta / "zips"
    zips.mkdir(parents=True, exist_ok=True)
    utiles = []
    for x in filas[:n]:
        pdf = carpeta / x["archivo"]
        try:
            motivo = bajar_pdf(x["url_documentos_buena_pro"], pdf, zips)
        except Exception as e:  # red, ZIP dañado: se informa y se sigue con la siguiente
            motivo = f"{type(e).__name__}: {e}"[:120]
        if motivo != "ok":
            print(f"  ✗ {x['archivo']}: {motivo}")
            continue
        ev = construir_evento(leer_texto(pdf), sha256_archivo(pdf), "candidata")
        ruc_ok = ev["ruc_ganador"] == x["ruc_ganador"]
        monto_ok = ev["monto"] is not None and abs(float(ev["monto"]) - float(x["monto"])) < 0.01
        marca = "✓" if ev["estado"] == "extraido" and ruc_ok else "·"
        print(f"  {marca} {x['archivo']}: estado={ev['estado']} ruc={'ok' if ruc_ok else ev['ruc_ganador']} "
              f"monto={'ok' if monto_ok else ev['monto']}")
        utiles.append(x)
    with open(carpeta / "esperado.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNAS)
        w.writeheader()
        w.writerows(utiles)
    print(f"{len(utiles)} PDF en {carpeta}; ✓ = texto seleccionable y RUC igual al del OCDS (úsalas en la app)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ocds", required=True, type=Path)
    ap.add_argument("--departamento", default="LA LIBERTAD")
    ap.add_argument("--desde", default="2026-09-01", help="fecha mínima de la buena pro (AAAA-MM-DD)")
    ap.add_argument("--salida", required=True, type=Path)
    ap.add_argument("--max", type=int, default=40)
    ap.add_argument("--incluir-ruc10", action="store_true", help="incluye personas naturales (por defecto solo RUC 20)")
    ap.add_argument("--descargar", type=int, default=0, help="baja y prueba las N primeras candidatas")
    ap.add_argument("--carpeta", type=Path, default=Path("data/actas"))
    a = ap.parse_args()
    filas = sorted(candidatas(a.ocds, a.departamento.upper(), a.desde, not a.incluir_ruc10),
                   key=lambda x: x["fecha_buena_pro"], reverse=True)[:a.max]
    a.salida.parent.mkdir(parents=True, exist_ok=True)
    with open(a.salida, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNAS)
        w.writeheader()
        w.writerows(filas)
    print(f"{len(filas)} candidatas en {a.salida}")
    for x in filas[:10]:
        print(f"  {x['fecha_buena_pro']}  {x['nomenclatura'][:40]:40s}  {x['ruc_ganador']}  {x['monto']}")
    if a.descargar:
        descargar_y_probar(filas, a.descargar, a.carpeta)


if __name__ == "__main__":
    main()
