"""Consumidor de la capa de velocidad con Spark (etapas 3 a 7 del workflow).

  3 Limpieza        Structured Streaming lee el evento (Kafka o, en el plan B, archivos JSON con el
                    mismo esquema) con trigger availableNow: tipos, RUC, seudonimización → silver/eventos_acta
  4 Procesamiento   unión con el padrón SUNAT y con gold/perfil_proveedor; rubro; reglas de calidad
  5 Almacenamiento  Parquet Snappy en silver/eventos_enriquecidos y silver/rechazados/acta
  6 Análisis        probabilidad de volver a ganar en 90 días, prioridad, garantía y producto
  7 Resultados      lead en gold/leads y runs/<request_id>/resultado.json

Uso (lo llama el workflow; también sirve en la VM con Kafka local):
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
      src/streaming/consumidor_spark.py --etapa limpieza --fuente kafka --request-id <id>
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.calidad.reglas import (aplicar_reglas, id_proveedor, nombre_publicable, reglas_sunat,  # noqa: E402
                                ruc_valido)
from src.calidad.ruc import obtener_sal  # noqa: E402
from src.comun import rutas  # noqa: E402
from src.comun.run_log import carpeta_corrida, etapa  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402

RAIZ_REPO = Path(__file__).resolve().parents[2]
ESQUEMA_JSON = RAIZ_REPO / "schemas" / "evento_adjudicacion.schema.json"
PAQUETE_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
LIMA = timezone(timedelta(hours=-5))
NOMBRES = {"limpieza": "3 Limpieza", "procesamiento": "4 Procesamiento", "almacenamiento": "5 Almacenamiento",
           "analisis": "6 Análisis", "resultados": "7 Resultados"}


# ---------------- utilidades ----------------
def esquema_spark() -> T.StructType:
    """Esquema de Spark derivado del contrato JSON: el mismo para Kafka y para el plan B."""
    props = json.loads(ESQUEMA_JSON.read_text(encoding="utf-8"))["properties"]
    campos = []
    for nombre, p in props.items():
        tipos = p["type"] if isinstance(p["type"], list) else [p["type"]]
        tipo = T.DoubleType() if "number" in tipos else T.StringType()
        campos.append(T.StructField(nombre, tipo, True))
    return T.StructType(campos)


def staging(request_id: str, nombre: str) -> str:
    return str(carpeta_corrida(request_id) / "staging" / nombre)


def guardar_muestra(df, request_id: str, nombre: str, n: int = 20) -> None:
    filas = [json.loads(x) for x in df.limit(n).toJSON().collect()]
    destino = carpeta_corrida(request_id) / "muestras" / f"{nombre}.json"
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(json.dumps(filas, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def leer_si_existe(spark, ruta: str):
    try:
        return spark.read.parquet(ruta)
    except Exception:
        print(f"::warning::No existe {ruta}; la etapa sigue sin esa tabla.")
        return None


# ---------------- 3 Limpieza (Structured Streaming) ----------------
def limpieza(spark, rid: str, fuente: str, c):
    esquema = esquema_spark()
    if fuente == "kafka":
        crudo = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", rutas.streaming("bootstrap"))
                 .option("subscribe", rutas.streaming("topico"))
                 .option("startingOffsets", "earliest").load())
        ev = (crudo.select(F.from_json(F.col("value").cast("string"), esquema).alias("e"),
                           F.col("topic").alias("kafka_topico"), F.col("partition").alias("kafka_particion"),
                           F.col("offset").alias("kafka_offset"))
              .select("e.*", "kafka_topico", "kafka_particion", "kafka_offset"))
    else:
        ev = (spark.readStream.schema(esquema).option("multiLine", "true")   # el evento se guarda con sangría
              .json(rutas.streaming("entrada_archivos")))
    sal = obtener_sal()
    limpio = (ev.filter(F.col("request_id") == rid)
              .withColumn("monto", F.col("monto").cast("decimal(18,2)"))
              .withColumn("fecha_buena_pro", F.to_date("fecha_buena_pro"))
              .withColumn("entidad", F.upper(F.trim("entidad")))
              .withColumn("descripcion", F.trim(F.regexp_replace("descripcion", r"\s+", " ")))
              .withColumn("ruc_valido", F.coalesce(ruc_valido("ruc_ganador"), F.lit(False)))
              .withColumn("es_persona_natural", F.col("ruc_ganador").startswith("10"))
              .withColumn("id_proveedor", id_proveedor("ruc_ganador", sal))
              .withColumn("empresa", nombre_publicable("razon_social", "ruc_ganador"))
              .withColumn("procesado_en", F.current_timestamp())
              .withColumnRenamed("estado", "estado_extraccion")   # 'estado' queda para el de SUNAT
              .drop("ruc_ganador", "razon_social"))
    destino = rutas.ruta("eventos_acta")

    def escribir_lote(lote, _id_lote):
        # foreachBatch: cada micro-lote se agrega a silver con la partición del request_id
        lote.write.mode("append").partitionBy("request_id").parquet(destino)

    q = (limpio.writeStream.foreachBatch(escribir_lote)
         .option("checkpointLocation", f"{rutas.streaming('checkpoint')}/{rid}/limpieza")
         .trigger(availableNow=True).start())
    q.awaitTermination()
    silver = spark.read.parquet(destino).filter(F.col("request_id") == rid)
    c.entrada = 1
    c.salida = silver.count()
    c.detalle = f"fuente={fuente}"
    guardar_muestra(silver.drop("id_proveedor"), rid, "silver")


# ---------------- 4 Procesamiento ----------------
def procesamiento(spark, rid: str, c):
    ev = spark.read.parquet(rutas.ruta("eventos_acta")).filter(F.col("request_id") == rid)
    c.entrada = ev.count()
    sunat = leer_si_existe(spark, rutas.ruta("sunat"))
    if sunat is not None:
        ev = ev.join(sunat.select("id_proveedor", "estado", "condicion", "ubigeo", "departamento_cod",
                                  "provincia_cod"), "id_proveedor", "left")
    else:
        for col_ in ("estado", "condicion", "ubigeo", "departamento_cod", "provincia_cod"):
            ev = ev.withColumn(col_, F.lit(None).cast("string"))
    perfil = leer_si_existe(spark, rutas.ruta("perfil_proveedor"))
    columnas_perfil = ["n_adj_365", "monto_365", "entidades_365", "n_adj_90", "dias_desde_ultima",
                       "rubro_principal", "es_mype"]
    if perfil is not None:
        disponibles = [x for x in columnas_perfil if x in perfil.columns]
        ev = ev.join(perfil.select("id_proveedor", *disponibles), "id_proveedor", "left")
    tipos = {"rubro_principal": "string", "es_mype": "boolean"}   # Parquet no admite columnas sin tipo
    for col_ in columnas_perfil:
        if col_ not in ev.columns:
            ev = ev.withColumn(col_, F.lit(None).cast(tipos.get(col_, "double")))

    ruta_clasif = rutas.ruta("modelos", "clasificador_rubro")
    try:
        from pyspark.ml import PipelineModel
        modelo = PipelineModel.load(ruta_clasif)
        base = ev.withColumn("descripcion", F.coalesce("descripcion", F.lit("")))
        ev = modelo.transform(base).select(*base.columns, F.col("rubro_predicho").alias("rubro"))
    except Exception:
        print("::warning::Sin clasificador de rubro; se usa el rubro principal del proveedor.")
        ev = ev.withColumn("rubro", F.col("rubro_principal"))

    reglas = {
        "acta_en_revision_manual": F.col("estado_extraccion") == "revision_manual",
        "ruc_invalido": ~F.col("ruc_valido"),
        "monto_no_positivo": F.coalesce(F.col("monto") <= 0, F.lit(True)),
        "fecha_futura_o_nula": F.coalesce(F.col("fecha_buena_pro") > F.current_date(), F.lit(True)),
        **reglas_sunat(),
    }
    aceptados, rechazados = aplicar_reglas(ev, reglas)
    todo = aceptados.withColumn("motivos_rechazo", F.array().cast("array<string>")).unionByName(rechazados)
    todo.write.mode("overwrite").parquet(staging(rid, "enriquecido"))
    filas = todo.collect()
    motivos = sorted({m for f in filas for m in (f["motivos_rechazo"] or [])})
    n_ok = sum(1 for f in filas if not f["motivos_rechazo"])
    calidad = {"reglas_evaluadas": list(reglas), "aceptados": n_ok, "rechazados": len(filas) - n_ok,
               "motivos": motivos}
    (carpeta_corrida(rid) / "calidad.json").write_text(json.dumps(calidad, ensure_ascii=False, indent=2), encoding="utf-8")
    guardar_muestra(todo.drop("id_proveedor"), rid, "enriquecido")
    c.salida = calidad["aceptados"]
    c.detalle = f"rechazados={calidad['rechazados']}; motivos={','.join(motivos) or '-'}"


# ---------------- 5 Almacenamiento ----------------
def almacenamiento(spark, rid: str, c):
    todo = spark.read.parquet(staging(rid, "enriquecido"))
    c.entrada = todo.count()
    ok = todo.filter(F.size("motivos_rechazo") == 0).drop("motivos_rechazo")
    rech = todo.filter(F.size("motivos_rechazo") > 0)
    ok.write.mode("overwrite").partitionBy("request_id").parquet(rutas.ruta("eventos_enriquecidos"))
    rech.write.mode("overwrite").partitionBy("request_id").parquet(rutas.ruta("rechazados", "acta"))
    guardados = spark.read.parquet(rutas.ruta("eventos_enriquecidos")).filter(F.col("request_id") == rid).count() if not ok.isEmpty() else 0
    c.salida = guardados
    c.detalle = f"parquet snappy; aceptados={guardados}; rechazados={rech.count()}"


# ---------------- 6 Análisis ----------------
def analisis(spark, rid: str, c):
    try:
        ev = spark.read.parquet(rutas.ruta("eventos_enriquecidos")).filter(F.col("request_id") == rid)
    except Exception:
        ev = None
    if ev is None or ev.count() == 0:
        c.entrada, c.salida, c.detalle = 0, 0, "sin eventos aceptados"
        spark.createDataFrame([], "request_id string").write.mode("overwrite").parquet(staging(rid, "analisis"))
        return
    c.entrada = ev.count()
    modelo_usado, puntuado = "sin_modelo", ev.withColumn("probabilidad", F.lit(None).cast("double"))
    try:
        from pyspark.ml import PipelineModel
        from pyspark.ml.functions import vector_to_array

        from src.modelo.features import preparar_para_prediccion  # lo aporta src/modelo
        for nombre in ("rf", "lr"):
            ruta = rutas.ruta("modelos", nombre)
            try:
                modelo = PipelineModel.load(ruta)
            except Exception:
                continue
            puntuado = (modelo.transform(preparar_para_prediccion(ev))
                        .withColumn("probabilidad", vector_to_array("probability")[1])
                        .drop("features", "rawPrediction", "probability", "prediction"))
            modelo_usado = nombre
            break
    except ImportError:
        print("::warning::src/modelo todavía no está en el repositorio; se publica sin probabilidad.")

    umbrales = {}
    try:
        umbrales = json.loads(spark.read.text(rutas.ruta("modelos", "umbrales.json")).collect()[0][0])
    except Exception:
        pass
    alta, media = umbrales.get("alta"), umbrales.get("media")
    prioridad = (F.when(F.col("probabilidad").isNull() | F.lit(alta is None), "sin_modelo")
                 .when(F.col("probabilidad") >= F.lit(alta or 0), "alta")
                 .when(F.col("probabilidad") >= F.lit(media or 0), "media").otherwise("baja"))
    pct, uit, umbral_uit = (rutas.negocio("porcentaje_garantia"), rutas.negocio("uit_soles"),
                            rutas.negocio("umbral_uit_garantia"))
    garantia_aplica = (F.when((F.col("moneda") == "PEN") & F.lit(uit is not None),
                              F.col("monto") > F.lit((uit or 0) * umbral_uit)).otherwise(F.lit(None).cast("boolean")))
    producto = F.when(F.col("es_mype").cast("boolean"),
                      F.lit("Capital de trabajo (si opta por la retención) o carta fianza")).otherwise("Carta fianza")
    resultado = (puntuado.withColumn("prioridad", prioridad)
                 .withColumn("garantia_estimada", F.round(F.col("monto").cast("double") * pct, 2))
                 .withColumn("garantia_aplica", garantia_aplica)
                 .withColumn("producto_sugerido", producto)
                 .withColumn("modelo", F.lit(modelo_usado)))
    resultado.write.mode("overwrite").parquet(staging(rid, "analisis"))
    c.salida = resultado.count()
    c.detalle = f"modelo={modelo_usado}"


# ---------------- 7 Resultados ----------------
def resultados(spark, rid: str, fuente: str, c):
    df = spark.read.parquet(staging(rid, "analisis"))
    filas = df.collect() if "id_proveedor" in df.columns else []
    c.entrada = len(filas)
    calidad = json.loads((carpeta_corrida(rid) / "calidad.json").read_text(encoding="utf-8"))
    evento = json.loads((carpeta_corrida(rid) / "evento.json").read_text(encoding="utf-8"))
    generado = datetime.now(LIMA).isoformat(timespec="seconds")
    if filas:
        f = filas[0].asDict()
        lead = {
            "id_proveedor": f["id_proveedor"], "empresa": f["empresa"], "entidad": f.get("entidad"),
            "nomenclatura": f.get("nomenclatura"), "monto": float(f["monto"]) if f.get("monto") is not None else None,
            "moneda": f.get("moneda"), "garantia_estimada": f.get("garantia_estimada"),
            "garantia_aplica": f.get("garantia_aplica"), "producto_sugerido": f["producto_sugerido"],
            "probabilidad": f.get("probabilidad"), "prioridad": f["prioridad"], "rubro": f.get("rubro"),
            "departamento": f.get("departamento_cod"), "provincia": f.get("provincia_cod"),
            "historial": {k: f.get(k) for k in ("n_adj_365", "monto_365", "entidades_365", "n_adj_90",
                                                "dias_desde_ultima", "rubro_principal")},
        }
        df.write.mode("overwrite").partitionBy("request_id").parquet(rutas.ruta("leads"))
        estado = "lead"
    else:
        lead = None
        estado = "revision_manual" if evento["estado"] == "revision_manual" else "rechazado"
    resultado = {"request_id": rid, "estado": estado, "generado_en": generado, "fuente_streaming": fuente,
                 "motivos_rechazo": calidad.get("motivos", []), "lead": lead}
    (carpeta_corrida(rid) / "resultado.json").write_text(
        json.dumps(resultado, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    c.salida = 1 if lead else 0
    c.detalle = f"estado={estado}"
    print(json.dumps(resultado, ensure_ascii=False, indent=2, default=str))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--etapa", required=True, choices=list(NOMBRES))
    ap.add_argument("--request-id", required=True)
    ap.add_argument("--fuente", default="kafka", choices=["kafka", "archivos"])
    a = ap.parse_args()
    paquetes = [PAQUETE_KAFKA] if a.etapa == "limpieza" and a.fuente == "kafka" else None
    spark = crear_spark(f"consumidor-{a.etapa}", paquetes)
    with etapa(a.request_id, NOMBRES[a.etapa]) as c:
        if a.etapa == "limpieza":
            limpieza(spark, a.request_id, a.fuente, c)
        elif a.etapa == "procesamiento":
            procesamiento(spark, a.request_id, c)
        elif a.etapa == "almacenamiento":
            almacenamiento(spark, a.request_id, c)
        elif a.etapa == "analisis":
            analisis(spark, a.request_id, c)
        else:
            resultados(spark, a.request_id, a.fuente, c)
    spark.stop()


if __name__ == "__main__":
    main()
