"""Entrena el modelo base (regresión logística) y el definitivo (Random Forest con CrossValidator).

Uso: spark-submit --master yarn src/modelo/entrenar.py
Guarda gold/modelos/lr, gold/modelos/rf y gold/modelos/umbrales.json (cuantiles 50 y 80 de la
probabilidad del Random Forest en entrenamiento: definen prioridad media y alta).
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.comun import rutas  # noqa: E402
from src.comun.run_log import corrida_batch  # noqa: E402
from src.comun.spark import crear_spark  # noqa: E402
from src.modelo.features import FEATURES  # noqa: E402

SEMILLA = 42


def main():
    spark = crear_spark("entrenar")
    with corrida_batch("modelo_entrenar") as c:
        train = spark.read.parquet(rutas.ruta("dataset_modelo")).filter(F.col("conjunto") == "entrenamiento").cache()
        c.entrada = train.count()
        ensamblador = VectorAssembler(inputCols=FEATURES, outputCol="features")

        lr = Pipeline(stages=[ensamblador, LogisticRegression(featuresCol="features", labelCol="label", maxIter=100)])
        lr.fit(train).write().overwrite().save(rutas.ruta("modelos", "lr"))

        rf = RandomForestClassifier(featuresCol="features", labelCol="label", seed=SEMILLA)
        grilla = (ParamGridBuilder().addGrid(rf.numTrees, [50, 100]).addGrid(rf.maxDepth, [5, 8])
                  .addGrid(rf.minInstancesPerNode, [1, 10]).build())
        cv = CrossValidator(estimator=Pipeline(stages=[ensamblador, rf]), estimatorParamMaps=grilla,
                            evaluator=BinaryClassificationEvaluator(metricName="areaUnderPR"),
                            numFolds=3, seed=SEMILLA, parallelism=2)
        cv_modelo = cv.fit(train)
        mejor = cv_modelo.bestModel
        mejor.write().overwrite().save(rutas.ruta("modelos", "rf"))
        params = mejor.stages[-1]
        elegido = {"numTrees": params.getNumTrees, "maxDepth": params.getOrDefault("maxDepth"),
                   "minInstancesPerNode": params.getOrDefault("minInstancesPerNode"),
                   "pr_auc_cv": max(cv_modelo.avgMetrics)}

        prob = mejor.transform(train).select(vector_to_array("probability")[1].alias("p"))
        q50, q80 = prob.approxQuantile("p", [0.5, 0.8], 0.001)
        umbrales = {"media": q50, "alta": q80, "modelo": "rf", "hiperparametros": elegido}
        (spark.createDataFrame([(json.dumps(umbrales),)], "valor string").coalesce(1)
         .write.mode("overwrite").text(rutas.ruta("modelos", "umbrales.json")))
        c.salida = 2
        c.detalle = json.dumps(elegido)
        print("Hiperparámetros elegidos:", elegido)
        print("Umbrales de prioridad:", umbrales)
    spark.stop()


if __name__ == "__main__":
    main()
