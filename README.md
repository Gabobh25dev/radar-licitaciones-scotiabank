# Radar de adjudicaciones públicas · Scotiabank Perú

Proyecto integrador de Big Data y Analítica de Datos · UPAO 2026-20 · Grupo 6 · Docente: Armando Caballero Alvarado

- **App (Streamlit):** [URL: app de Streamlit]
- **Tablero (Data Studio):** [URL: informe de Data Studio]

## Problema y propuesta

1. Cuando una empresa de La Libertad gana una contratación pública, tiene pocos días hábiles para presentar una garantía de fiel cumplimiento del 10 % del contrato.
2. Scotiabank Perú no tiene un aviso que le diga quién acaba de ganar; detectarlo exige revisar el SEACE a mano.
3. El radar lee el acta de otorgamiento de la buena pro, la cruza con el historial del OECE (OCDS) y con el padrón RUC de la SUNAT, y estima la probabilidad de que el proveedor vuelva a ganar en 90 días.
4. El resultado es un lead con producto sugerido (carta fianza o capital de trabajo) y prioridad para el ejecutivo de Banca Empresa y Pyme.
5. Todo con datos públicos reales y presupuesto de S/ 0.00.

## Arquitectura

Arquitectura Lambda: la capa batch procesa la historia en la VM (HDFS + YARN + Spark) y la capa de velocidad procesa cada acta en GitHub Actions (Kafka + Spark Structured Streaming).

```mermaid
flowchart LR
  subgraph F[Fuentes]
    OCDS[OECE · OCDS]
    SUNAT[SUNAT · Padrón RUC]
    ACTA[Acta de buena pro PDF]
  end
  subgraph B[Capa batch · VM on-premise]
    HDFS[HDFS bronze] --> SPB[Spark silver<br/>calidad y unión por RUC] --> GOLD[Parquet gold<br/>perfil, estrella, modelos]
  end
  subgraph V[Capa de velocidad · GitHub Actions]
    EXT[Extracción<br/>pdfplumber] --> KAF[Kafka KRaft<br/>adjudicaciones-pdf] --> SSS[Spark Structured Streaming<br/>availableNow]
  end
  subgraph S[Servicio]
    REL[Release gold-vN]
    LAKE[Rama lake<br/>runs/request_id]
    SH[Google Sheets]
  end
  subgraph C[Consumo]
    APP[Streamlit]
    DS[Data Studio]
  end
  OCDS --> HDFS
  SUNAT --> HDFS
  GOLD --> REL --> SSS
  APP -- sube a rama entradas --> ACTA --> EXT
  SSS --> LAKE --> APP
  SSS --> SH --> DS
```

**Contratos entre capas:** `schemas/evento_adjudicacion.schema.json` (extracción → procesamiento), `schemas/resultado_acta.schema.json` (workflow → app), `config/rutas.yaml` (raíz HDFS o local) y Parquet con Snappy entre zonas.

## Estructura del repositorio

```
config/rutas.yaml            contrato de rutas (perfiles hdfs y local)
schemas/                     contratos JSON entre capas
src/comun/                   lectura de rutas, run_log y sesión de Spark
src/batch/                   capa batch: descarga, bronze → silver → gold, optimización y escalabilidad
src/extraccion/              extracción del acta (pdfplumber + regex)
src/streaming/               ingreso, productor Kafka, consumidor Spark y publicación en la rama lake
src/calidad/                 validación del RUC, seudonimización y reglas de calidad
src/modelo/                  features, modelos MLlib, evaluación y clasificador de rubro
src/consumo/                 exportación a Google Sheets
notebooks/eda.ipynb          análisis exploratorio sobre silver
app/                         interfaz Streamlit (5 páginas)
.github/workflows/           workflow pipeline_acta.yml (capa de velocidad)
metadatos/                   ficha de procedencia de las fuentes
evidencias/                  cifras que van al informe (las generan los scripts)
tests/                       pruebas unitarias con fixtures mínimos rotulados
```

Ramas: `main` (código), `entradas` (PDF cargados desde la app, `inbox/<request_id>.pdf`) y `lake` (resultados de cada corrida, `runs/<request_id>/`).

## Requisitos del entorno

| Componente | Versión |
|---|---|
| Sistema operativo de la VM | Debian 12 (4 vCPU, 7,8 GiB de RAM) |
| Java | OpenJDK 17 |
| Hadoop (HDFS y YARN) | 3.3.6, pseudodistribuido, `fs.defaultFS = hdfs://localhost:9000` |
| Spark | 3.5.1 |
| Python | 3.11 |
| Librerías | `requirements.txt` (pipeline) y `app/requirements.txt` (app) |

## Instalación

```bash
git clone https://github.com/<usuario>/<repositorio>.git
cd <repositorio>
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export PYTHONPATH=$PWD                  # los scripts importan src.*
export RADAR_SAL_RUC='<sal secreta>'    # la misma que el secreto de Actions; nunca en el código
pytest -q                               # pruebas unitarias
```

## Orden de ejecución desde cero (VM)

```bash
start-dfs.sh && start-yarn.sh
export RADAR_PERFIL=hdfs
python -m src.comun.rutas                                   # muestra las rutas del perfil activo

# 1. Descarga a bronze con SHA-256. OCDS: archivos anuales JSON Lines del OCP Data Registry
#    (réplica del portal del OECE). Cada archivo agrupa procesos por su última actualización, así que
#    para tener completas las adjudicaciones 2023-2025 se bajan los archivos 2023 a 2026.
for a in 2023 2024 2025 2026; do
  python -m src.batch.descargar --fuente ocds --anio $a --url "https://data.open-contracting.org/es/publication/135/download?name=$a.jsonl.gz"
done
python -m src.batch.descargar --fuente sunat --url "https://www2.sunat.gob.pe/padron_reducido_ruc.zip"

# 2. (Opcional) Esquema real del OCDS; las rutas ya están en src/batch/columnas_ocds.py
spark-submit --master yarn src/batch/inspeccionar_ocds.py

# 3. Pipeline batch completo: bronze → silver → gold, calidad, línea base y volumen
spark-submit --master yarn src/batch/run_all.py

# 4. Optimización (antes y después) y escalabilidad 10x y 100x
spark-submit --master yarn src/batch/unir_ocds_sunat.py --comparar --repeticiones 3
spark-submit --master yarn src/batch/escalabilidad.py --factores 1 10 100 --repeticiones 3

# 5. Modelos
spark-submit --master yarn src/modelo/features.py
spark-submit --master yarn src/modelo/entrenar.py
spark-submit --master yarn src/modelo/clasificador_rubro.py
spark-submit --master yarn src/modelo/evaluar.py            # imprime la tabla de métricas del informe
jupyter nbconvert --to notebook --execute --inplace notebooks/eda.ipynb   # gráficos del EDA en evidencias/eda/

# 6. Publicar la vista gold para la capa de velocidad
python -m src.batch.empaquetar_gold
python -m src.batch.publicar_release --repo <usuario>/<repositorio> --tag gold-v1   # usa GITHUB_TOKEN
```

### Columnas reales del OCDS

Verificadas sobre los archivos 2023 a 2026 (JSON del estándar OCDS 1.1). Grano de silver: una adjudicación a un proveedor.

| Concepto | Campo en el archivo descargado |
|---|---|
| Identificador del proceso (ocid) | `ocid` |
| Nomenclatura | `tender.title` |
| RUC del proveedor ganador | `awards[].suppliers[].id` (`PE-RUC-<11 dígitos>`; los consorcios traen un código SEACE y se rechazan por RUC inválido) |
| Monto adjudicado | `awards[].value.amount` y `awards[].value.currency` |
| Fecha de la buena pro | `awards[].date` |
| Clasificación del ítem | segmento UNSPSC de `awards[].items[0].additionalClassifications` (o del código CUBSO) |
| Departamento de la entidad | `parties[rol buyer].address.department` |

Periodo analizado: buena pro entre el 1/1/2023 y el 31/12/2025 (`negocio.periodo_inicio` y `periodo_fin` en `config/rutas.yaml`).

## Capa de velocidad (GitHub Actions)

1. Crear las ramas `entradas` y `lake` (vacías).
2. **Settings → Secrets and variables → Actions → Secrets:** `GCP_SA_JSON` (clave JSON de la cuenta de servicio), `SHEET_ID` (id de la hoja) y `RADAR_SAL_RUC`.
3. **Settings → Secrets and variables → Actions → Variables:** `GOLD_TAG` con la etiqueta del release vigente (por ejemplo, `gold-v1`).
4. Probar desde la pestaña Actions con *Run workflow* (`request_id` y `pdf_path` de un acta ya subida a `entradas/inbox/`).

El workflow corre solo en `ubuntu-latest` (runner estándar, gratuito en repositorios públicos); nunca en runners *larger*.

## Configuración de secretos

| Dónde | Secreto | Para qué |
|---|---|---|
| GitHub Actions | `GCP_SA_JSON` | escribir en la hoja de Google Sheets |
| GitHub Actions | `SHEET_ID` | identificar la hoja |
| GitHub Actions y VM | `RADAR_SAL_RUC` | sal del hash de los RUC de personas naturales |
| Streamlit Cloud | `GITHUB_TOKEN` | token fine-grained de este repositorio: Contents y Actions (lectura y escritura), vence el 31/12/2026 |
| Streamlit Cloud | `GITHUB_REPO` | `usuario/repositorio` |
| Streamlit Cloud | `DATA_STUDIO_URL` | enlace del tablero |

Ejemplo de `.streamlit/secrets.toml` para probar la app en local (este archivo está en `.gitignore`):

```toml
GITHUB_TOKEN = "github_pat_..."
GITHUB_REPO = "usuario/repositorio"
DATA_STUDIO_URL = "https://lookerstudio.google.com/..."
```

Cuenta de servicio de Google: proyecto de Google Cloud sin facturación, solo con la API de Google Sheets activada; la hoja se comparte con el correo de la cuenta de servicio como editor. La hoja tiene tres pestañas: `leads`, `kpis` y `run_log`.

## Despliegue en Streamlit Community Cloud

1. Entrar a share.streamlit.io con la cuenta de GitHub.
2. *Create app* → repositorio, rama `main`, archivo principal `app/Inicio.py`.
3. En *Advanced settings → Secrets*, pegar `GITHUB_TOKEN`, `GITHUB_REPO` y `DATA_STUDIO_URL`.
4. Abrir la app desde una red externa (datos móviles) y cargar un acta.

Para probarla en local: `pip install -r app/requirements.txt && streamlit run app/Inicio.py`.

## Integrantes y roles

| Integrante | Rol (2.ª mitad del semestre) | Código a cargo |
|---|---|---|
| Barreto Houghton, Gabriel | Coordinación, capa de consumo y despliegue | estructura, README, `config/`, `schemas/`, `src/comun/`, `app/`, `.streamlit/` |
| Goicochea Vargas, Stefano Rosel | Ingeniería de datos | `src/batch/`, `src/streaming/` (ingreso, consumidor y publicación), `.github/workflows/` |
| Choncen Gutierrez, Daniela Estefany | Calidad y documentación | `src/extraccion/`, `src/streaming/productor_kafka.py`, `src/calidad/`, `metadatos/`, `tests/` |
| Colona Chávez, Fabricio Alessandro | Análisis y modelado | `src/modelo/`, `notebooks/eda.ipynb`, `src/consumo/` |

## Datos y privacidad

- Fuentes públicas: OECE (Portal de Contrataciones Abiertas, OCDS), SUNAT (Padrón reducido del RUC) y actas del SEACE.
- Los datos no se suben al repositorio; se descargan de su fuente y se registran con SHA-256 en `metadatos/`.
- Los RUC de personas naturales (inician con 10) se reemplazan por SHA-256 con sal antes de salir de silver, y sus nombres no se publican.
- Sin datos simulados: las únicas réplicas son las de la prueba de escalabilidad, que se escriben fuera de silver y gold.
