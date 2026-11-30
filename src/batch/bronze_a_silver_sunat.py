"""Bronze → silver del padrón reducido del RUC (SUNAT).

Uso: spark-submit --master yarn src/batch/bronze_a_silver_sunat.py
Salida: silver/sunat (Parquet Snappy) y gold/sunat_servicio (sin nombres, para el release), con el RUC 10 seudonimizado. No se particiona por ubigeo para que
Spark no convierta los códigos (por ejemplo, "01") en números al descubrir particiones.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.batch import utilidades as u  # noqa: E402
from src.batch.columnas_ocds import LECTURA_SUNAT, POSICIONES_SUNAT  # noqa: E402
from src.calidad.reglas import id_proveedor, nombre_publicable, ruc_valido  # noqa: E402
from src.calidad.ruc import obtener_sal  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def transformar(crudo, sal: str):
    cols = crudo.columns
    df = crudo.select(*[F.col(f"`{cols[i]}`").alias(nombre) for nombre, i in POSICIONES_SUNAT.items()])
    df = (df.withColumn("ruc", F.trim("ruc"))
            .filter(ruc_valido("ruc"))
            .dropDuplicates(["ruc"])
            .withColumn("estado", F.upper(F.trim("estado")))
            .withColumn("condicion", F.upper(F.trim("condicion")))
            # el padrón trae «-» cuando no hay ubigeo: queda nulo en lugar de un código inventado
            .withColumn("ubigeo", F.when(F.lpad(F.trim("ubigeo"), 6, "0").rlike(r"^\d{6}$"),
                                         F.lpad(F.trim("ubigeo"), 6, "0")))
            .withColumn("departamento_cod", F.substring("ubigeo", 1, 2))
            .withColumn("provincia_cod", F.substring("ubigeo", 1, 4))
            .withColumn("es_persona_natural", F.col("ruc").startswith("10"))
            .withColumn("id_proveedor", id_proveedor("ruc", sal))
            .withColumn("nombre", nombre_publicable("nombre", "ruc")))
    return df.select("id_proveedor", "nombre", "es_persona_natural", "estado", "condicion", "ubigeo",
                     "departamento_cod", "provincia_cod")


def main(spark=None):
    propia = spark is None
    spark = spark or crear_spark("bronze_a_silver_sunat")
    with corrida_batch("bronze_a_silver_sunat") as c:
        crudo = (spark.read.options(**LECTURA_SUNAT).option("recursiveFileLookup", "true")
                 .csv(rutas.ruta("sunat_crudo")))
        c.entrada = crudo.count()
        transformar(crudo, obtener_sal()).write.mode("overwrite").parquet(rutas.ruta("sunat"))
        silver = spark.read.parquet(rutas.ruta("sunat"))
        c.salida = silver.count()
        c.detalle = f"descartados (RUC inválido o duplicado)={c.entrada - c.salida}"
        # Vista de servicio para el release (la descarga cada corrida de Actions): sin nombres y solo la
        # población del radar: RUC que no son de persona natural (todo el país), RUC 10 con domicilio en
        # La Libertad y todos los ganadores del histórico OCDS. Pasa de ~750 MB a ~30 MB.
        cols = ["id_proveedor", "estado", "condicion", "ubigeo", "departamento_cod", "provincia_cod"]
        poblacion = silver.filter(~F.col("es_persona_natural") |
                                  (F.col("departamento_cod") == rutas.negocio("departamento_foco"))).select(*cols)
        if u.existe(spark, rutas.ruta("ocds")):
            ganadores = spark.read.parquet(rutas.ruta("ocds")).select("id_proveedor").distinct()
            poblacion = poblacion.unionByName(silver.join(ganadores, "id_proveedor", "left_semi").select(*cols))
        servicio = poblacion.dropDuplicates(["id_proveedor"])
        servicio.repartition(4).sortWithinPartitions("id_proveedor").write.mode("overwrite").parquet(
            rutas.ruta("sunat_servicio"))
        c.detalle += f"; sunat_servicio={spark.read.parquet(rutas.ruta('sunat_servicio')).count()}"
    if propia:
        spark.stop()


if __name__ == "__main__":
    main()
