"""Corre la capa batch completa con una sola sesión de Spark.

Orden: volumen de fuentes → OCDS a silver → SUNAT a silver → unión optimizada y reglas SUNAT
→ gold (perfil y estrella) → línea base de mercado.
Cada paso deja su fila en evidencias/batch_run_log.csv.

Uso (VM): RADAR_PERFIL=hdfs spark-submit --master yarn src/batch/run_all.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.batch import (bronze_a_silver_ocds, bronze_a_silver_sunat, columnas_ocds,  # noqa: E402
                       gold_perfil_y_dimensional, linea_base_mercado, unir_ocds_sunat, volumen_fuentes)
from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def main():
    columnas_ocds.verificar()
    print(f"Perfil: {rutas.perfil()} · raíz: {rutas.raiz()}")
    spark = crear_spark("run_all")
    with corrida_batch("run_all"):
        for paso in (volumen_fuentes, bronze_a_silver_ocds, bronze_a_silver_sunat, unir_ocds_sunat,
                     gold_perfil_y_dimensional, linea_base_mercado):
            print(f"→ {paso.__name__.split('.')[-1]}")
            paso.main(spark)
    spark.stop()


if __name__ == "__main__":
    main()
