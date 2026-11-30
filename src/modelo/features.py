"""Dataset del modelo «el proveedor gana otra adjudicación en los 90 días siguientes».

Para cada fecha de corte (mensual) se calcula el perfil de los proveedores con al menos una
adjudicación en los 365 días previos, y la etiqueta real se toma de los datos: 1 si el proveedor
gana otra adjudicación en (corte, corte + 90 días]; 0 si no.

Partición temporal: entrenamiento con cortes cuya etiqueta termina hasta --fin-entrenamiento
(por defecto 2024-12-31) y prueba con cortes desde --inicio-prueba (por defecto 2025-01-01).

Uso: spark-submit --master yarn src/modelo/features.py
"""
import argparse
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.comun import rutas  # noqa: E402

FEATURES = ["n_adj_365", "log_monto_365", "entidades_365", "n_adj_90", "dias_desde_ultima"]


def preparar_para_prediccion(df):
    """Mismo tratamiento de nulos en entrenamiento y en la capa de velocidad.
    Un proveedor sin historial tiene 0 adjudicaciones y la última hace más de 365 días."""
    return (df.withColumn("n_adj_365", F.coalesce(F.col("n_adj_365").cast("double"), F.lit(0.0)))
              .withColumn("log_monto_365", F.log1p(F.coalesce(F.col("monto_365").cast("double"), F.lit(0.0))))
              .withColumn("entidades_365", F.coalesce(F.col("entidades_365").cast("double"), F.lit(0.0)))
              .withColumn("n_adj_90", F.coalesce(F.col("n_adj_90").cast("double"), F.lit(0.0)))
              .withColumn("dias_desde_ultima", F.coalesce(F.col("dias_desde_ultima").cast("double"), F.lit(366.0))))


def cortes_mensuales(desde: date, hasta: date) -> list[date]:
    salida, d = [], date(desde.year, desde.month, 1)
    while d <= hasta:
        salida.append(d)
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    return salida


def dataset_en_corte(adj, corte: date, horizonte: int, ventana: int):
    from src.batch.gold_perfil_y_dimensional import perfil_proveedor
    perfil = perfil_proveedor(adj, corte.isoformat(), ventana)
    fin = corte + timedelta(days=horizonte)
    futuros = (adj.filter((F.col("fecha_buena_pro") > F.lit(corte)) & (F.col("fecha_buena_pro") <= F.lit(fin)))
               .select("id_proveedor").distinct().withColumn("label", F.lit(1.0)))
    return (perfil.join(futuros, "id_proveedor", "left")
            .withColumn("label", F.coalesce("label", F.lit(0.0))))


def construir(spark, fin_entrenamiento: date, inicio_prueba: date):
    adj = spark.read.parquet(rutas.ruta("adjudicaciones")).cache()
    h, v = rutas.negocio("horizonte_etiqueta_dias"), rutas.negocio("ventana_perfil_dias")
    minimo, maximo = adj.agg(F.min("fecha_buena_pro"), F.max("fecha_buena_pro")).collect()[0]
    partes = []
    for corte in cortes_mensuales(minimo + timedelta(days=v), maximo - timedelta(days=h)):
        if corte + timedelta(days=h) <= fin_entrenamiento:
            conjunto = "entrenamiento"
        elif corte >= inicio_prueba:
            conjunto = "prueba"
        else:
            continue  # cortes cuya etiqueta cruza la frontera: se descartan para evitar fuga
        partes.append(dataset_en_corte(adj, corte, h, v).withColumn("conjunto", F.lit(conjunto)))
    if not partes:
        raise SystemExit("No hay cortes suficientes: revisa el rango de fechas del histórico.")
    df = partes[0]
    for p in partes[1:]:
        df = df.unionByName(p, allowMissingColumns=True)
    return preparar_para_prediccion(df)


def main():
    from src.comun.run_log import corrida_batch
    from src.comun.spark import crear_spark
    ap = argparse.ArgumentParser()
    ap.add_argument("--fin-entrenamiento", default="2024-12-31")
    ap.add_argument("--inicio-prueba", default="2025-01-01")
    a = ap.parse_args()
    spark = crear_spark("features")
    with corrida_batch("modelo_features") as c:
        df = construir(spark, date.fromisoformat(a.fin_entrenamiento), date.fromisoformat(a.inicio_prueba))
        df.write.mode("overwrite").partitionBy("conjunto").parquet(rutas.ruta("dataset_modelo"))
        res = spark.read.parquet(rutas.ruta("dataset_modelo")).groupBy("conjunto").agg(
            F.count("*").alias("n"), F.sum("label").alias("positivos")).collect()
        c.salida = sum(r["n"] for r in res)
        c.detalle = "; ".join(f"{r['conjunto']}: n={r['n']} positivos={int(r['positivos'])}" for r in res)
        print(c.detalle)
    spark.stop()


if __name__ == "__main__":
    main()
