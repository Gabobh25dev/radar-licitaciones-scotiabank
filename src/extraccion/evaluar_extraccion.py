"""Exactitud del extractor por campo, comparando con el registro OCDS de la misma adjudicación.

Entrada:
  --actas   carpeta con los PDF reales descargados del SEACE (no se suben al repositorio)
  --esperado CSV con una fila por acta: archivo,nomenclatura,ruc_ganador,monto,fecha_buena_pro
            (valores copiados del registro OCDS de esa adjudicación)
Salida: evidencias/exactitud_extraccion.csv (una fila por campo) y el detalle por acta en consola.

Uso:
  python -m src.extraccion.evaluar_extraccion --actas data/actas --esperado metadatos/actas_esperado.csv
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun import rutas  # noqa: E402
from src.extraccion.extraer_acta import construir_evento, leer_texto, sha256_archivo  # noqa: E402

CAMPOS = ["nomenclatura", "ruc_ganador", "monto", "fecha_buena_pro"]


def igual(campo: str, extraido, esperado: str) -> bool:
    if extraido is None or esperado in (None, ""):
        return False
    if campo == "monto":
        try:
            return abs(float(extraido) - float(esperado)) < 0.01
        except ValueError:
            return False
    return str(extraido).strip().upper() == str(esperado).strip().upper()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--actas", required=True, type=Path)
    ap.add_argument("--esperado", required=True, type=Path)
    a = ap.parse_args()

    with open(a.esperado, encoding="utf-8") as f:
        esperados = list(csv.DictReader(f))
    aciertos = {c: 0 for c in CAMPOS}
    revision_manual = 0
    for fila in esperados:
        pdf = a.actas / fila["archivo"]
        evento = construir_evento(leer_texto(pdf), sha256_archivo(pdf), "evaluacion")
        revision_manual += evento["estado"] == "revision_manual"
        detalle = []
        for c in CAMPOS:
            ok = igual(c, evento[c], fila.get(c))
            aciertos[c] += ok
            detalle.append(f"{c}={'ok' if ok else 'X'}")
        print(fila["archivo"], evento["estado"], " ".join(detalle))

    n = len(esperados)
    salida = rutas.ruta_local("evidencias", "exactitud_extraccion.csv")
    salida.parent.mkdir(parents=True, exist_ok=True)
    with open(salida, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["campo", "actas", "aciertos", "exactitud"])
        for c in CAMPOS:
            w.writerow([c, n, aciertos[c], round(aciertos[c] / n, 4) if n else None])
        w.writerow(["revision_manual", n, revision_manual, round(revision_manual / n, 4) if n else None])
    print(f"Resultado en {salida}")


if __name__ == "__main__":
    main()
