"""Extracción del acta de otorgamiento de la buena pro → evento JSON (schemas/evento_adjudicacion).

Uso:
  python -m src.extraccion.extraer_acta --pdf acta.pdf --request-id acta-20261126-101500-a1b2c3 --salida evento.json

Reglas:
- Si el PDF no tiene texto seleccionable, el evento sale con estado = revision_manual y campos en null.
- Si el RUC no pasa el dígito verificador, ruc_ganador = null y estado = revision_manual.
- Nunca se completan campos a mano ni con valores por defecto.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.calidad.ruc import validar_ruc  # noqa: E402
from src.extraccion.patrones import COMPILADOS  # noqa: E402

RAIZ_REPO = Path(__file__).resolve().parents[2]
ESQUEMA = RAIZ_REPO / "schemas" / "evento_adjudicacion.schema.json"
MIN_CARACTERES = 50
CAMPOS = ["nomenclatura", "entidad", "item", "ruc_ganador", "razon_social", "monto", "moneda",
          "fecha_buena_pro", "descripcion"]


def sha256_archivo(ruta: Path) -> str:
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


def leer_texto(ruta_pdf: Path) -> str:
    import pdfplumber
    with pdfplumber.open(ruta_pdf) as pdf:
        return "\n".join((p.extract_text() or "") for p in pdf.pages)


def normalizar(texto: str) -> str:
    texto = texto.replace(" ", " ")
    texto = re.sub(r"[ \t]+", " ", texto)
    return re.sub(r"\n\s*\n+", "\n", texto).strip()


def convertir_monto(texto: str) -> float | None:
    """Acepta 1,234,567.89 · 1.234.567,89 · 1 234 567.89."""
    t = texto.replace(" ", "")
    if "," in t and "." in t:
        t = t.replace(",", "") if t.rfind(".") > t.rfind(",") else t.replace(".", "").replace(",", ".")
    elif "," in t:
        partes = t.split(",")
        t = t.replace(",", ".") if len(partes) == 2 and len(partes[1]) == 2 else t.replace(",", "")
    elif t.count(".") > 1:
        t = t.replace(".", "")
    try:
        return round(float(t), 2)
    except ValueError:
        return None


def convertir_fecha(texto: str) -> str | None:
    literal = re.fullmatch(r"(\d{1,2})\s+de\s+([a-záéíóú]+)\s+del?\s+(\d{4})", texto.strip(), re.I)
    if literal:
        meses = "enero febrero marzo abril mayo junio julio agosto septiembre octubre noviembre diciembre".split()
        d, mes, y = literal.groups()
        try:
            return date(int(y), meses.index(mes.lower()) + 1, int(d)).isoformat()
        except ValueError:
            return None
    m = re.match(r"(\d{1,2})[/\-](\d{1,2})[/\-](\d{4})", texto)
    if not m:
        return None
    d, mth, y = map(int, m.groups())
    try:
        return date(y, mth, d).isoformat()
    except ValueError:
        return None


def moneda_de(simbolo: str | None) -> str | None:
    if not simbolo:
        return None
    return "USD" if "$" in simbolo else "PEN"


def extraer_campos(texto: str) -> dict:
    """Aplica los patrones de src/extraccion/patrones.py sobre el texto del acta."""
    texto = normalizar(texto)
    salida = {c: None for c in CAMPOS}
    for campo, patrones in COMPILADOS.items():
        for patron in patrones:
            m = patron.search(texto)
            if not m:
                continue
            valor = m.group("v").strip(" .,;:-")
            if campo == "monto":
                salida["monto"] = convertir_monto(valor)
                salida["moneda"] = moneda_de(m.groupdict().get("moneda"))
            elif campo == "fecha_buena_pro":
                salida[campo] = convertir_fecha(valor)
            elif campo in ("razon_social", "entidad"):
                salida[campo] = re.sub(r"\s+", " ", valor).upper()
            else:
                salida[campo] = re.sub(r"\s+", " ", valor)
            if salida[campo] is not None:
                break
    if salida["moneda"] is None and salida["monto"] is not None:
        if re.search(r"S/\.?", texto):
            salida["moneda"] = "PEN"
        elif re.search(r"US\$", texto):
            salida["moneda"] = "USD"
    return salida


def construir_evento(texto: str, sha256_pdf: str, request_id: str) -> dict:
    if len(normalizar(texto)) < MIN_CARACTERES:
        campos = {c: None for c in CAMPOS}
        estado = "revision_manual"
    else:
        campos = extraer_campos(texto)
        estado = "extraido"
        if campos["ruc_ganador"] is not None and not validar_ruc(campos["ruc_ganador"]):
            campos["ruc_ganador"] = None
        if campos["ruc_ganador"] is None or campos["monto"] is None:
            estado = "revision_manual"
    return {**campos, "estado": estado, "sha256_pdf": sha256_pdf, "request_id": request_id}


def validar_evento(evento: dict) -> None:
    import jsonschema
    esquema = json.loads(ESQUEMA.read_text(encoding="utf-8"))
    jsonschema.validate(evento, esquema)


def main():
    ap = argparse.ArgumentParser(description="Extrae el evento de adjudicación de un acta PDF")
    ap.add_argument("--pdf", required=True, type=Path)
    ap.add_argument("--request-id", required=True)
    ap.add_argument("--salida", required=True, type=Path)
    ap.add_argument("--registrar", action="store_true", help="registra la etapa en run_log (capa de velocidad)")
    a = ap.parse_args()

    def ejecutar():
        texto = leer_texto(a.pdf)
        evento = construir_evento(texto, sha256_archivo(a.pdf), a.request_id)
        validar_evento(evento)
        a.salida.parent.mkdir(parents=True, exist_ok=True)
        a.salida.write_text(json.dumps(evento, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(evento, ensure_ascii=False, indent=2))
        return evento

    if a.registrar:
        from src.comun.run_log import etapa
        with etapa(a.request_id, "2 Extracción") as c:
            c.entrada = 1
            evento = ejecutar()
            c.salida = 1
            c.detalle = f"estado={evento['estado']}"
    else:
        ejecutar()


if __name__ == "__main__":
    main()
