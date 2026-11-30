"""Clasificador de rubro con TF-IDF sobre la descripción del objeto, con etiquetas del propio OCDS.

Etiqueta: segmento UNSPSC (2 dígitos) del primer ítem adjudicado, tal como lo publica el OCDS (columna «clasificacion»).
Se entrenan las clases con al menos --min-ejemplos ejemplos; partición temporal (≤2024 / 2025).
El modelo guardado no necesita la etiqueta para predecir: la capa de velocidad lo aplica a la
descripción del acta y obtiene la columna rubro_predicho.

Uso: spark-submit --master yarn src/modelo/clasificador_rubro.py [--min-ejemplos 200]
"""
import argparse
import csv
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.ml.classification import LogisticRegression  # noqa: E402
from pyspark.ml.evaluation import MulticlassClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import (HashingTF, IDF, IndexToString, RegexTokenizer,  # noqa: E402
                                StopWordsRemover, StringIndexer)
from pyspark.sql import functions as F  # noqa: E402

from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-ejemplos", type=int, default=200)
    ap.add_argument("--anio-prueba", type=int, default=2025)
    a = ap.parse_args()
    spark = crear_spark("clasificador_rubro")
    with corrida_batch("modelo_clasificador_rubro") as c:
        base = (spark.read.parquet(rutas.ruta("adjudicaciones"))
                .select("descripcion", "clasificacion", "anio")
                .dropna(subset=["descripcion", "clasificacion"]))
        frecuentes = (base.filter(F.col("anio") < a.anio_prueba).groupBy("clasificacion").count()
                      .filter(F.col("count") >= a.min_ejemplos).select("clasificacion"))
        datos = base.join(frecuentes, "clasificacion", "left_semi")
        train = datos.filter(F.col("anio") < a.anio_prueba).cache()
        test = datos.filter(F.col("anio") == a.anio_prueba)
        c.entrada = train.count()

        tokenizer = RegexTokenizer(inputCol="descripcion", outputCol="tokens", pattern=r"[^\p{L}\p{N}]+",
                                   minTokenLength=3)
        stop = StopWordsRemover(inputCol="tokens", outputCol="tokens_limpios",
                                stopWords=StopWordsRemover.loadDefaultStopWords("spanish"))
        tf = HashingTF(inputCol="tokens_limpios", outputCol="tf", numFeatures=1 << 16)
        preparado = tf.transform(stop.transform(tokenizer.transform(train)))
        idf = IDF(inputCol="tf", outputCol="tfidf", minDocFreq=3).fit(preparado)
        indexador = StringIndexer(inputCol="clasificacion", outputCol="label").fit(train)
        entrenamiento = indexador.transform(idf.transform(preparado))
        lr = LogisticRegression(featuresCol="tfidf", labelCol="label", maxIter=50, regParam=0.01,
                                family="multinomial").fit(entrenamiento)
        a_texto = IndexToString(inputCol="prediction", outputCol="rubro_predicho", labels=indexador.labels)
        modelo = PipelineModel(stages=[tokenizer, stop, tf, idf, lr, a_texto])
        modelo.write().overwrite().save(rutas.ruta("modelos", "clasificador_rubro"))

        pred = indexador.transform(modelo.transform(test))
        ev = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
        exactitud = ev.evaluate(pred, {ev.metricName: "accuracy"})
        f1 = ev.evaluate(pred, {ev.metricName: "f1"})
        archivo = rutas.ruta_local("evidencias", "metricas_modelo.csv")
        nuevo = not archivo.exists()
        with open(archivo, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if nuevo:
                w.writerow(["fecha", "modelo", "segmento", "n", "positivos", "pr_auc", "recall", "precision_at_50"])
            w.writerow([datetime.now().isoformat(timespec="seconds"),
                        f"Clasificador de rubro TF-IDF ({len(indexador.labels)} clases): exactitud={exactitud:.4f}; f1={f1:.4f}",
                        "prueba", test.count(), "", "", "", ""])
        c.salida = len(indexador.labels)
        c.detalle = f"clases={len(indexador.labels)}; exactitud={exactitud:.4f}; f1={f1:.4f}"
        print(c.detalle)
    spark.stop()


if __name__ == "__main__":
    main()
