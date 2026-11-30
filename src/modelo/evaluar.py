"""Evalúa en la prueba 2025: referencia trivial, regresión logística (base) y Random Forest (definitivo).

Métricas: PR-AUC, recall (umbral 0,5) y precision@50 (promedio por fecha de corte: los 50 leads
que un ejecutivo puede visitar en una semana). También por segmento: provincia de Trujillo,
resto de La Libertad y, si el OCDS trae el indicador, MYPE.

Uso: spark-submit --master yarn src/modelo/evaluar.py
Imprime la tabla tal como va en el informe y la guarda en evidencias/metricas_modelo.csv.
"""
import csv
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402

K = 50
COLUMNAS = ["fecha", "modelo", "segmento", "n", "positivos", "pr_auc", "recall", "precision_at_50"]


def metricas(df, k: int = K) -> dict:
    """df con columnas label, score, pred y fecha_corte."""
    n = df.count()
    pos = df.filter("label = 1").count()
    if n == 0 or pos == 0:
        return {"n": n, "positivos": pos, "pr_auc": None, "recall": None, "precision_at_50": None}
    pr_auc = BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label",
                                           metricName="areaUnderPR").evaluate(df)
    recall = df.filter("label = 1 AND pred = 1").count() / pos
    w = Window.partitionBy("fecha_corte").orderBy(F.desc("score"), F.rand(42))
    top = df.withColumn("rk", F.row_number().over(w)).filter(F.col("rk") <= k)
    p_at_k = top.groupBy("fecha_corte").agg(F.avg("label").alias("p")).agg(F.avg("p")).collect()[0][0]
    return {"n": n, "positivos": pos, "pr_auc": round(pr_auc, 4), "recall": round(recall, 4),
            "precision_at_50": round(p_at_k, 4) if p_at_k is not None else None}


def segmentos(df):
    depto = rutas.negocio("departamento_foco")
    segs = {"todos": df,
            "La Libertad · provincia de Trujillo": df.filter(F.col("provincia_cod") == f"{depto}01"),
            "La Libertad · otras provincias": df.filter((F.col("departamento_cod") == depto) &
                                                        (F.col("provincia_cod") != f"{depto}01"))}
    if "es_mype" in df.columns:
        segs["MYPE"] = df.filter(F.col("es_mype") == True)  # noqa: E712
        segs["no MYPE"] = df.filter(F.col("es_mype") == False)  # noqa: E712
    return segs


def main():
    spark = crear_spark("evaluar")
    with corrida_batch("modelo_evaluar") as c:
        test = spark.read.parquet(rutas.ruta("dataset_modelo")).filter(F.col("conjunto") == "prueba").cache()
        c.entrada = test.count()
        predicciones = {
            "Referencia trivial (ganó en los últimos 90 días)":
                test.withColumn("score", (F.col("n_adj_90") > 0).cast("double"))
                    .withColumn("pred", (F.col("n_adj_90") > 0).cast("double")),
        }
        for nombre, carpeta in (("Regresión logística (base)", "lr"), ("Random Forest (definitivo)", "rf")):
            modelo = PipelineModel.load(rutas.ruta("modelos", carpeta))
            predicciones[nombre] = (modelo.transform(test)
                                    .withColumn("score", vector_to_array("probability")[1])
                                    .withColumn("pred", F.col("prediction")))
        filas = []
        ahora = datetime.now().isoformat(timespec="seconds")
        for nombre, pdf in predicciones.items():
            pdf = pdf.cache()
            for seg, sdf in segmentos(pdf).items():
                filas.append({"fecha": ahora, "modelo": nombre, "segmento": seg, **metricas(sdf)})
        archivo = rutas.ruta_local("evidencias", "metricas_modelo.csv")
        nuevo = not archivo.exists()
        with open(archivo, "a", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=COLUMNAS)
            if nuevo:
                w.writeheader()
            w.writerows(filas)
        print(f"\n| Modelo | Segmento | n | Positivos | PR-AUC | Recall | Precision@{K} |")
        print("|---|---|---|---|---|---|---|")
        for r in filas:
            print(f"| {r['modelo']} | {r['segmento']} | {r['n']} | {r['positivos']} | {r['pr_auc']} | "
                  f"{r['recall']} | {r['precision_at_50']} |")
        c.salida = len(filas)
    spark.stop()


if __name__ == "__main__":
    main()
