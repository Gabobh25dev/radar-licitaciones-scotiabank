"""Productor: publica el evento del acta en el tópico adjudicaciones-pdf de Kafka.

Uso:
  python -m src.streaming.productor_kafka --evento lake/runs/<id>/evento.json --request-id <id>

Valida el evento contra schemas/evento_adjudicacion.schema.json antes de enviarlo. Deja en
runs/<request_id>/kafka.json el tópico, la partición y el offset del mensaje.
Termina con código 2 si no logra conectarse a Kafka: el workflow usa ese código para pasar al
plan B (fuente de archivos con el mismo esquema).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun import rutas  # noqa: E402
from src.comun.run_log import carpeta_corrida  # noqa: E402
from src.extraccion.extraer_acta import validar_evento  # noqa: E402


def conectar(bootstrap: str, espera_max: int):
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable

    limite = time.time() + espera_max
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all", retries=3,
            )
        except NoBrokersAvailable:
            if time.time() > limite:
                raise
            print("Kafka todavía no responde; reintento en 3 s…")
            time.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--evento", required=True, type=Path)
    ap.add_argument("--request-id", required=True)
    ap.add_argument("--espera-max", type=int, default=90, help="segundos para esperar a que Kafka arranque")
    a = ap.parse_args()

    evento = json.loads(a.evento.read_text(encoding="utf-8"))
    validar_evento(evento)
    topico, bootstrap = rutas.streaming("topico"), rutas.streaming("bootstrap")
    try:
        productor = conectar(bootstrap, a.espera_max)
    except Exception as e:
        print(f"No se pudo conectar a Kafka ({e}). Se usará el plan B.")
        sys.exit(2)

    meta = productor.send(topico, key=a.request_id, value=evento).get(timeout=30)
    productor.flush()
    info = {"fuente": "kafka", "topico": meta.topic, "particion": meta.partition, "offset": meta.offset,
            "clave": a.request_id}
    (carpeta_corrida(a.request_id) / "kafka.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
    print(json.dumps(info))


if __name__ == "__main__":
    main()
