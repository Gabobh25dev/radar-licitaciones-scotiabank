"""Las reglas en Spark deben dar el mismo resultado que las funciones puras de src/calidad/ruc.py.

Se omite si pyspark o Java no están disponibles. Datos: RUC públicos de bancos y un RUC 10 de prueba.
"""
import pytest

pyspark = pytest.importorskip("pyspark")

from src.calidad.reglas import aplicar_reglas, id_proveedor, reglas_adjudicacion, ruc_valido  # noqa: E402
from src.calidad.ruc import seudonimizar_ruc, validar_ruc  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[1]").appName("pruebas").getOrCreate()
    yield s
    s.stop()


def test_ruc_valido_igual_que_python(spark):
    rucs = ["20100047218", "20100130204", "10123456781", "20100047219", "123", None]
    df = spark.createDataFrame([(r,) for r in rucs], "ruc string")
    resultado = {r["ruc"]: r["ok"] for r in df.select("ruc", ruc_valido("ruc").alias("ok")).collect()}
    for r in rucs[:-1]:
        assert bool(resultado[r]) == validar_ruc(r)


def test_hash_spark_igual_que_python(spark):
    sal = "sal-de-prueba"
    df = spark.createDataFrame([("10123456781",), ("20100047218",)], "ruc string")
    filas = {r["ruc"]: r["id"] for r in df.select("ruc", id_proveedor("ruc", sal).alias("id")).collect()}
    assert filas["10123456781"] == seudonimizar_ruc("10123456781", sal)
    assert filas["20100047218"] == "20100047218"


def test_aplicar_reglas_separa_y_explica(spark):
    df = spark.sql("""
        SELECT * FROM VALUES
          ('20100047218', 100.0, date'2025-05-01'),
          ('20100047219', 100.0, date'2025-05-01'),
          ('20100130204', -5.0, date'2025-05-01')
        AS t(ruc, monto, fecha_buena_pro)""")
    ok, rech = aplicar_reglas(df, reglas_adjudicacion())
    assert ok.count() == 1
    motivos = {r["ruc"]: r["motivos_rechazo"] for r in rech.collect()}
    assert motivos["20100047219"] == ["ruc_invalido"]
    assert motivos["20100130204"] == ["monto_no_positivo"]
