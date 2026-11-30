# Evidencias

Los scripts escriben aquí las cifras que van al informe. Ninguna se escribe a mano.

| Archivo | Lo genera | Sección del informe |
|---|---|---|
| `volumen_fuentes.csv` | `src/batch/volumen_fuentes.py` | 1.7 y 3.1 |
| `../metadatos/ficha_procedencia.csv` | `src/batch/volumen_fuentes.py` (a partir de `metadatos/descargas.csv`) | 3.1 |
| `batch_run_log.csv` | todos los scripts de `src/batch/` y `src/modelo/` | 3.2 a 3.5 |
| `calidad_reglas.csv` | `src/batch/bronze_a_silver_ocds.py` y `src/batch/unir_ocds_sunat.py` | 3.4 |
| `optimizacion_broadcast.csv` | `src/batch/unir_ocds_sunat.py --comparar` | 3.6 |
| `escalabilidad.csv` | `src/batch/escalabilidad.py` | 3.7 |
| `linea_base_mercado.csv` | `src/batch/linea_base_mercado.py` | 1.4 |
| `linea_base_seace.csv` | cronometraje manual (plantilla con encabezados) | 1.4 |
| `exactitud_extraccion.csv` | `src/extraccion/evaluar_extraccion.py` | 3.3 |
| `metricas_modelo.csv` | `src/modelo/evaluar.py` y `src/modelo/clasificador_rubro.py` | 4.2 y 4.3 |
| `eda/*.png` | `notebooks/eda.ipynb` | 4.1 |
