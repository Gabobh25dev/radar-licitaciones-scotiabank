# Runbook de despliegue · Radar de adjudicaciones (Grupo 6)

Todo es gratuito: GitHub (repositorio público, runner `ubuntu-latest`), Streamlit Community Cloud, Google Cloud **sin facturación** (solo API de Sheets), Google Sheets y Looker Studio (Data Studio). Ningún paso pide tarjeta. Si alguna pantalla la pide, detente: estás en el lugar equivocado.

**Dónde se corre:** «VM» es la terminal de la VM Debian; «Navegador» es Firefox **dentro de la VM** (así los archivos y el portapapeles están en un solo lugar).

**Orden por prioridad:** batch y release (pasos 1 a 4) → app (5 a 7) → primera acta, hoja y tablero (8 a 11) → modelos (10 y 12) → optimización, EDA y capturas (13 a 15) → escalabilidad 100x (16).

Tiempos de referencia medidos con los mismos datos en una máquina de 4 núcleos y Spark local: batch 7,5 min, features 2,5 min, entrenamiento 3 min, clasificador 6 min y evaluación 40 s. En la VM con YARN y 2 ejecutores cuenta el doble.

---

## Paso 0 · Navegador · GitHub (10 min)

**0.1 Unir los arreglos a `main`.**
Abre `https://github.com/gabobh25dev/radar-licitaciones-scotiabank/compare/main...claude/kind-pascal-lm6jxr` → **Create pull request** → **Create pull request** → **Merge pull request** → **Confirm merge**.
Si funcionó: el PR aparece morado («Merged»).

**0.2 Token fine-grained (lo usan la app y la VM).**
`https://github.com/settings/personal-access-tokens/new`:
- Token name: `radar-app` · Resource owner: `gabobh25dev`
- Expiration: **Custom** → `2026-12-31`
- Repository access: **Only select repositories** → `radar-licitaciones-scotiabank`
- Permissions → Repository permissions: **Contents: Read and write** y **Actions: Read and write** (Metadata queda en Read only)
- **Generate token** → copia el `github_pat_…` en un archivo de texto de la VM (`~/token.txt`). GitHub no lo vuelve a mostrar.

**0.3 Rama `entradas`.**
`https://github.com/gabobh25dev/radar-licitaciones-scotiabank/branches` → **New branch** → Branch name `entradas`, Source `main` → **Create new branch**.
La rama `lake` no la creas tú: la crea el workflow en su primera corrida.

---

## Paso 1 · VM · Preparar el entorno (10 min)

```bash
cd ~ && git clone https://github.com/gabobh25dev/radar-licitaciones-scotiabank.git radar-despliegue
```

```bash
cd ~/radar-despliegue && python3.11 -m venv .venv && .venv/bin/pip install -q -r requirements.txt nbconvert ipykernel
```

Sal secreta para el hash de los RUC 10 (la misma va luego a GitHub; no se pierde):

```bash
[ -f ~/.radar_sal ] || (openssl rand -hex 32 > ~/.radar_sal && chmod 600 ~/.radar_sal)
```

Archivo de entorno (cada terminal nueva empieza con `source ~/radar.env`):

```bash
cat > ~/radar.env <<'EOF'
export REPO=gabobh25dev/radar-licitaciones-scotiabank
export RAIZ=$HOME/radar-despliegue
export RADAR_PERFIL=hdfs
export PYTHONPATH=$RAIZ
export RADAR_SAL_RUC="$(cat $HOME/.radar_sal)"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export PYSPARK_PYTHON=$RAIZ/.venv/bin/python
export PYSPARK_DRIVER_PYTHON=$RAIZ/.venv/bin/python
export SPARK_SUBMIT_BIN="${SPARK_HOME:-$RAIZ/.venv/lib/python3.11/site-packages/pyspark}/bin/spark-submit"
export SUBMIT="$SPARK_SUBMIT_BIN --master yarn --driver-memory 1536m --num-executors 2 --executor-cores 2 --executor-memory 1g"
source $RAIZ/.venv/bin/activate
cd $RAIZ
EOF
```

```bash
source ~/radar.env && start-dfs.sh && start-yarn.sh && jps && $SPARK_SUBMIT_BIN --version 2>&1 | grep version && df -h ~ | tail -1 && pytest -q
```

Si funcionó: `jps` lista NameNode, DataNode, ResourceManager y NodeManager; la versión dice `3.5.1`; quedan **10 GB libres o más**; `pytest` termina en `passed`.
Si falla:
- Falta un demonio en `jps`: `stop-yarn.sh; stop-dfs.sh; start-dfs.sh; start-yarn.sh`.
- Menos de 10 GB libres: libera espacio en la VM antes de seguir; los datos ocupan ~2,5 GB locales más ~2 GB en HDFS, y la réplica 100x suma ~1,5 GB más.

---

## Paso 2 · VM · Descargar las fuentes (5 a 15 min, según tu conexión)

OCDS: archivos anuales JSON Lines del **OCP Data Registry, publicación 135**, la réplica oficial del portal del OECE (licencia CC BY 4.0). Cada archivo agrupa los procesos por su **última actualización**, no por fecha de buena pro. Para tener completas las adjudicaciones de 2023 a 2025 hacen falta los archivos **2023, 2024, 2025 y 2026**: el 21 % de las buenas pro de 2025 está en el archivo 2026. Ese es el mínimo para la partición temporal (entrenamiento 2023-2024, prueba 2025).

```bash
for a in 2023 2024 2025 2026; do python -m src.batch.descargar --fuente ocds --anio $a --url "https://data.open-contracting.org/es/publication/135/download?name=$a.jsonl.gz"; done
```

```bash
python -m src.batch.descargar --fuente sunat --url "https://www2.sunat.gob.pe/padron_reducido_ruc.zip"
```

Si funcionó: cada archivo imprime `<nombre>  <bytes>  sha256=…` y una línea `→ hdfs://localhost:9000/radar/bronze/…`. Tamaños esperados: 2023 ≈ 53 MB, 2024 ≈ 126 MB, 2025 ≈ 149 MB, 2026 ≈ 155 MB y el padrón ≈ 396 MB (el TXT descomprimido ≈ 1,6 GB).
Si falla una descarga (error HTTP o de conexión): ábrela en Firefox con la misma URL, que se guarda en `~/Descargas`, y regístrala sin desactivar TLS:

```bash
python -m src.batch.descargar --fuente ocds --anio 2025 --url "https://data.open-contracting.org/es/publication/135/download?name=2025.jsonl.gz" --archivo ~/Descargas/2025.jsonl.gz
```

(Para la SUNAT: `--fuente sunat --archivo ~/Descargas/padron_reducido_ruc.zip`, con la misma URL.)

---

## Paso 3 · VM · Capa batch completa sobre YARN (15 a 25 min) → **Captura 2**

```bash
$SUBMIT src/batch/run_all.py 2>&1 | tee ~/run_all.log | grep -E "^→|Error|Traceback"; tail -8 evidencias/batch_run_log.csv | cut -c1-160
```

Si funcionó: aparecen seis flechas (`→ volumen_fuentes` … `→ linea_base_mercado`) y todas las filas del log terminan en `ok`. Referencia de mi prueba con los mismos archivos: `bronze_a_silver_ocds` con 352 937 de entrada y 149 457 de salida, SUNAT con 18 558 039 líneas, y `linea_base_mercado` con 1 264 adjudicaciones de 2025.

**Captura 2:** la terminal con esas líneas y `http://localhost:8088` (ResourceManager), donde `radar-run_all` figura con State `FINISHED` y FinalStatus `SUCCEEDED`.

Si falla:
- `Required executor memory … above the max threshold`: en `~/radar.env` cambia `--executor-memory 1g` por `--executor-memory 768m`, haz `source ~/radar.env` y repite.
- `running beyond virtual memory limits`: agrega a `$HADOOP_CONF_DIR/yarn-site.xml`, dentro de `<configuration>`, `<property><name>yarn.nodemanager.vmem-check-enabled</name><value>false</value></property>`; luego `stop-yarn.sh && start-yarn.sh` y repite.
- `ModuleNotFoundError` (yaml, etc.): no hiciste `source ~/radar.env` en esa terminal.

Cifras que deja este paso:
- `metadatos/ficha_procedencia.csv` → **Tabla 3.1** (registros y bytes por archivo; el total en MB por fuente está en `evidencias/volumen_fuentes.csv`).
- `evidencias/linea_base_mercado.csv` → **Tabla 1.2** (adjudicaciones, monto, proveedores y entidades de 2025, proveedores con domicilio fiscal en La Libertad).
- `evidencias/calidad_reglas.csv` → sección 3.4. El ~25 % de rechazo por `ruc_invalido` son **consorcios**: el OCDS los publica con un código SEACE de 7 dígitos, no con RUC. Es un dato real, no un error del script.

---

## Paso 4 · VM · Publicar el release `gold-v1` y las evidencias (5 min) → **URL 1**

```bash
python -m src.batch.empaquetar_gold && read -rs GITHUB_TOKEN < ~/token.txt && export GITHUB_TOKEN && python -m src.batch.publicar_release --repo $REPO --tag gold-v1
```

Si funcionó: `perfil_proveedor.zip` ≈ 1 MB y `sunat.zip` ≈ 22 MB; aparece `Se omite modelos.zip: no existe todavía.` (lo normal en este punto) y al final `Release: https://github.com/gabobh25dev/radar-licitaciones-scotiabank/releases/tag/gold-v1`.
Si falla con `403`: al token le falta **Contents: Read and write** (paso 0.2). Edítalo en `https://github.com/settings/personal-access-tokens`.

Sube las evidencias a `main` (la página de inicio de la app lee `evidencias/volumen_fuentes.csv`):

```bash
git config user.name "$(git log --author=Gabobh25dev -1 --format=%an)" && git config user.email "$(git log --author=Gabobh25dev -1 --format=%ae)" && git add evidencias metadatos && git commit -m "data: evidencias de la capa batch" && git push "https://x-access-token:${GITHUB_TOKEN}@github.com/$REPO.git" HEAD:main
```

**URL 1:** `https://github.com/gabobh25dev/radar-licitaciones-scotiabank/releases/tag/gold-v1`

---

## Paso 5 · Navegador · Cuenta de servicio de Google y hoja (15 min)

1. `https://console.cloud.google.com/projectcreate` → Project name `radar-licitaciones-g6` → **Create**. No asocies cuenta de facturación; si te la ofrece, cierra ese aviso.
2. Con ese proyecto seleccionado: `https://console.cloud.google.com/apis/library/sheets.googleapis.com` → **Enable**.
3. `https://console.cloud.google.com/iam-admin/serviceaccounts/create` → Service account name `radar-sheets` → **Create and continue** → no asignes rol → **Done**.
4. Haz clic en la cuenta creada → pestaña **Keys** → **Add key → Create new key → JSON → Create**. Se descarga un `.json` en `~/Descargas`. Copia el correo de la cuenta (`radar-sheets@radar-licitaciones-g6.iam.gserviceaccount.com`).
5. `https://sheets.new` → renómbrala `radar_licitaciones` → **Compartir** → pega el correo de la cuenta de servicio → rol **Editor** → desmarca «Notificar» → **Compartir**.
6. Copia el ID de la hoja: el texto entre `/d/` y `/edit` en la URL.

Las pestañas `leads`, `kpis` y `run_log` las crea el workflow en su primera corrida.
Si falla en el punto 4 con «Service account key creation is disabled»: tu cuenta pertenece a una organización con esa política. Crea el proyecto con una cuenta `@gmail.com` personal y repite.

---

## Paso 6 · Navegador · Secretos y variable del repositorio (5 min)

`https://github.com/gabobh25dev/radar-licitaciones-scotiabank/settings/secrets/actions` → **New repository secret**, tres veces:

| Name | Secret |
|---|---|
| `RADAR_SAL_RUC` | la salida de `cat ~/.radar_sal` en la VM |
| `GCP_SA_JSON` | el contenido completo del `.json` del paso 5.4 (ábrelo con un editor de texto, copia todo, de `{` a `}`) |
| `SHEET_ID` | el ID del paso 5.6 |

Pestaña **Variables** → **New repository variable** → Name `GOLD_TAG`, Value `gold-v1`.

Borra el `.json` de `~/Descargas` cuando termines.

---

## Paso 7 · Navegador · App en Streamlit Community Cloud (10 min) → **URL 2**

1. `https://share.streamlit.io` → **Continue with GitHub** → autoriza.
2. **Create app** → **Deploy a public app from GitHub**:
   Repository `gabobh25dev/radar-licitaciones-scotiabank` · Branch `main` · Main file path `app/Inicio.py` · App URL `radar-licitaciones-g6`.
3. **Advanced settings** → Python version **3.11** → Secrets:

```toml
GITHUB_TOKEN = "github_pat_…"
GITHUB_REPO = "gabobh25dev/radar-licitaciones-scotiabank"
DATA_STUDIO_URL = ""
```

4. **Save** → **Deploy**. Tarda 2 a 4 minutos.

Si funcionó: abre la página «Radar de adjudicaciones públicas» con la tabla de volumen (OCDS ≈ 414 mil registros y SUNAT ≈ 18,6 millones).
**URL 2:** `https://radar-licitaciones-g6.streamlit.app` (si el nombre estaba tomado, la que te asigne Streamlit).
Si falla: **Manage app** (abajo a la derecha) → lee el log. Si dice `ModuleNotFoundError`, revisa que el archivo principal sea `app/Inicio.py`.

---

## Paso 8 · VM · Ubicar tres actas reales de La Libertad (10 min)

El OCDS trae, por proceso, el enlace oficial del SEACE a «Documentos de Otorgamiento de Buena Pro» (`documentType = awardNotice`: un ZIP con el acta). Este script lista las adjudicaciones recientes de entidades de La Libertad con ganador RUC 20, baja los ZIP, saca el PDF y lo pasa por el extractor:

```bash
python -m src.extraccion.candidatas_actas --ocds data/ocds/2026.jsonl.gz --desde 2026-09-01 --salida metadatos/actas_candidatas.csv --descargar 20 --carpeta data/actas
```

Si funcionó: líneas con `✓` (texto seleccionable y RUC igual al del OCDS). Elige **tres `✓`**, de preferencia de entidades distintas. Los PDF quedan en `~/radar-despliegue/data/actas/`.
Si falla:
- Todas en `HTTP 403`: el SEACE bloqueó la descarga por script. Abre en Firefox la columna `url_documentos_buena_pro` de `metadatos/actas_candidatas.csv`, descomprime el ZIP, guarda el PDF del acta en `data/actas/` con el nombre de la columna `archivo` y verifícalo con `python -m src.extraccion.extraer_acta --pdf data/actas/<archivo> --request-id prueba-01 --salida /tmp/e.json` (debe decir `"estado": "extraido"`).
- Menos de tres `✓`: repite con `--desde 2026-08-01 --descargar 40`.
- Una `·` con `ruc=None` es un acta escaneada (sin texto). No sirve: descártala.

Exactitud de la extracción (sección 3.3) con las actas bajadas:

```bash
python -m src.extraccion.evaluar_extraccion --actas data/actas --esperado data/actas/esperado.csv
```

→ `evidencias/exactitud_extraccion.csv`.

---

## Paso 9 · Navegador · Primera acta de punta a punta (10 min) → **Captura 5** y **URL 3**

En la app (URL 2) → **Cargar acta** → arrastra el primer PDF `✓` desde `~/radar-despliegue/data/actas/` → **Procesar**. La app salta al **Monitor** y las ocho etapas van pasando a verde (6 a 9 min; la primera corrida descarga Spark y Kafka).

Si funcionó: las 8 etapas en «completada» y el botón «Abrir la corrida y sus logs en GitHub Actions».
**Captura 5:** en esa página de GitHub Actions, el job `acta` con los steps `1 Ingreso` a `8 Publicación` en verde.
**URL 3:** `https://github.com/gabobh25dev/radar-licitaciones-scotiabank/tree/lake/runs/<request_id>` (el `request_id` lo muestra el monitor).

En esta primera corrida el lead sale con prioridad `sin_modelo`: los modelos entran al release en el paso 12.
Si falla, abre el step en rojo en GitHub Actions:
- `1 Ingreso` con `pdf_path`: la rama `entradas` no existe (paso 0.3).
- `3 Limpieza` con `Falta la variable de entorno RADAR_SAL_RUC`: falta ese secreto (paso 6).
- `7 Resultados` con error de `gspread` o `PERMISSION_DENIED`: la hoja no está compartida como Editor con la cuenta de servicio (paso 5.5).
- `4 Procesamiento` con motivo `sin_coincidencia_sunat`: el ganador es una persona natural de fuera de La Libertad sin historial (queda fuera del padrón de servicio). Usa otra acta `✓`.

Cifra: en `runs/<request_id>/run_log.json`, la duración total (fin de `8 Publicación` menos inicio de `1 Ingreso`) → **Tabla 4.7**.

---

## Paso 10 · VM · Modelos en segundo plano (30 a 45 min; mientras tanto, haz el paso 11)

```bash
nohup bash -c "$SUBMIT src/modelo/features.py && $SUBMIT src/modelo/entrenar.py > evidencias/entrenamiento_salida.txt && $SUBMIT src/modelo/clasificador_rubro.py && $SUBMIT src/modelo/evaluar.py > evidencias/evaluacion_salida.txt" > ~/modelos.log 2>&1 &
```

Para saber si terminó: `grep -c "^modelo_.*,ok," evidencias/batch_run_log.csv` debe dar `4`.
Si falla (el conteo se queda corto y `jobs` ya no muestra el proceso): `grep -E "Error|Traceback" ~/modelos.log | head`. Si es memoria, aplica las soluciones del paso 3 y relanza el mismo comando.

---

## Paso 11 · Navegador · Tablero en Looker Studio (15 min) → **Captura 7** y **URL 4**

1. `https://lookerstudio.google.com` → **Crear → Informe** → conector **Hojas de cálculo de Google** → autoriza → hoja `radar_licitaciones` → pestaña `kpis` → «Usar la primera fila como encabezados» marcado → **Añadir → Añadir al informe**.
2. Borra la tabla que se crea por defecto. **Añadir un gráfico → Tarjeta de resultados**, cuatro veces. En cada tarjeta: Métrica `valor` (Suma) → **Añadir un filtro → Crear filtro** → Incluir · `indicador` · Igual a · el texto exacto:
   - `Leads detectados en los últimos 7 días`
   - `Monto adjudicado detectado en 7 días (S/)`
   - `Leads de prioridad alta en 7 días (%)`
   - `Tiempo medio de detección por acta (min)`
   En **Estilo**, ponle a cada tarjeta ese texto como título.
3. Nombra el informe `Radar de adjudicaciones · KPIs` → **Compartir → Gestionar acceso** → «Cualquier persona de Internet con el enlace puede ver» → copia el enlace.

**Captura 7:** el informe en modo «Ver» con las cuatro tarjetas.
**URL 4:** el enlace copiado (`https://lookerstudio.google.com/reporting/…`).
Ponlo en la app: share.streamlit.io → tu app → **⋮ → Settings → Secrets** → `DATA_STUDIO_URL = "<URL 4>"` → **Save**.
Ponlo en el README: `https://github.com/gabobh25dev/radar-licitaciones-scotiabank/edit/main/README.md` → reemplaza `[URL: app de Streamlit]` por la URL 2 y `[URL: informe de Data Studio]` por la URL 4 → **Commit changes**.

---

## Paso 12 · VM y navegador · Modelos al release y actas 2 y 3 (20 min) → **Captura 6**

Cuando el paso 10 dé `4`:

```bash
python -m src.batch.empaquetar_gold && python -m src.batch.publicar_release --repo $REPO --tag gold-v1 && cat evidencias/entrenamiento_salida.txt evidencias/evaluacion_salida.txt
```

Si funcionó: sube `modelos.zip` (≈ 7 MB) y se imprimen los hiperparámetros y la tabla de métricas.
Cifras:
- `evidencias/entrenamiento_salida.txt` → **Tabla 4.2** (`numTrees`, `maxDepth`, `minInstancesPerNode` y `pr_auc_cv`).
- `evidencias/metricas_modelo.csv` → **Tablas 4.3 y 4.4** (PR-AUC, recall y precision@50 por modelo y segmento). La fila «Clasificador de rubro TF-IDF» trae la exactitud del clasificador.

En la app, carga las actas `✓` 2 y 3 (igual que en el paso 9). Ahora el lead trae probabilidad, prioridad y rubro predicho.
**Captura 6:** la página **Resultados** de la app con la ficha del lead: empresa, monto, garantía, probabilidad, prioridad y producto sugerido.

---

## Paso 13 · VM · Optimización de la unión (15 min) → **Captura 3**

```bash
$SUBMIT src/batch/unir_ocds_sunat.py --comparar --repeticiones 3 --esperar
```

Cuando la terminal diga `Spark UI abierta…`, abre en Firefox `http://localhost:4040/SQL/` → la última consulta → el plan muestra el nodo **BroadcastHashJoin**.
**Captura 3:** ese plan, más la terminal, donde el plan impreso también dice `BroadcastHashJoin`. Luego pulsa Enter en la terminal.
Cifra: `evidencias/optimizacion_broadcast.csv` → **Tabla 3.6** (segundos de `base` y de `optimizado` por repetición).

---

## Paso 14 · VM · Gráficos del EDA (5 min) → **Captura 4**

```bash
jupyter nbconvert --to notebook --execute --inplace notebooks/eda.ipynb && ls evidencias/eda/
```

Si funcionó: `01_rubros_monto.png`, `02_dias_hasta_siguiente.png` y `03_provincia_anio.png`. Esos tres archivos son la captura 4. El rubro aparece como **segmento UNSPSC de 2 dígitos** (por ejemplo, `72` es construcción y mantenimiento).

---

## Paso 15 · VM y navegador · HDFS, evidencias y commits (10 min) → **Capturas 1 y 8**

```bash
hdfs dfs -ls -R /radar | grep '^d' && hdfs dfs -du -h /radar /radar/bronze /radar/silver /radar/gold
```

**Captura 1:** esa salida (las zonas bronze, silver y gold con sus tablas y tamaños).

```bash
git add evidencias metadatos notebooks/eda.ipynb && git commit -m "data: métricas, optimización, EDA y actas evaluadas" && git push "https://x-access-token:${GITHUB_TOKEN}@github.com/$REPO.git" HEAD:main
```

**Captura 8:** `https://github.com/gabobh25dev/radar-licitaciones-scotiabank/graphs/contributors` y `https://github.com/gabobh25dev/radar-licitaciones-scotiabank/commits/main`.
Hoy el historial tiene **tres** cuentas: el trabajo de modelo, notebook y Sheets se subió con `Gabobh25dev`. Para que salgan las cuatro, **Fabricio** hace un commit propio desde su cuenta. Por ejemplo, redacta las tres «Interpretación» del notebook con las cifras de los gráficos: `https://github.com/gabobh25dev/radar-licitaciones-scotiabank/edit/main/notebooks/eda.ipynb`, o mejor desde su clon. No se reescribe el historial ni se atribuyen commits a nombre de otra persona.

---

## Paso 16 · VM · Escalabilidad 1x, 10x y 100x (40 a 70 min, al final)

```bash
$SUBMIT src/batch/escalabilidad.py --factores 1 10 100 --repeticiones 3 --limpiar 2>&1 | grep -E "^x[0-9]|Error"
```

Si funcionó: nueve líneas `x1 …`, `x10 …` y `x100 …` con filas y segundos. Las réplicas van a `/radar/escalabilidad` (fuera de silver y gold, nunca alimentan el análisis) y `--limpiar` las borra al terminar cada factor.
Cifra: `evidencias/escalabilidad.csv` → **Tabla 3.7**. Después:

```bash
git add evidencias && git commit -m "data: prueba de escalabilidad" && git push "https://x-access-token:${GITHUB_TOKEN}@github.com/$REPO.git" HEAD:main
```

Si falla en 100x por disco o memoria: escribe en el informe que 100x no se completó en esta VM, con el error, y reporta 1x y 10x. No se rellena.

---

## De dónde sale cada cifra del informe

| Tabla | Archivo | Paso |
|---|---|---|
| 3.1 Registros y MB por fuente | `metadatos/ficha_procedencia.csv` (por archivo) y `evidencias/volumen_fuentes.csv` (MB por fuente) | 3 |
| 1.1 Cronometraje manual | `evidencias/linea_base_seace.csv` (lo llenas tú) | — |
| 1.2 Mercado 2025 | `evidencias/linea_base_mercado.csv` | 3 |
| 3.6 Difusión antes y después | `evidencias/optimizacion_broadcast.csv` | 13 |
| 3.7 Escalabilidad | `evidencias/escalabilidad.csv` | 16 |
| 4.2 Hiperparámetros y PR-AUC de CV | `evidencias/entrenamiento_salida.txt` | 12 |
| 4.3 y 4.4 Métricas por modelo y segmento; exactitud del rubro | `evidencias/metricas_modelo.csv` | 12 |
| 4.7 Duración del recorrido del acta | rama `lake`: `runs/<request_id>/run_log.json` | 9 y 12 |
| 3.3 Exactitud de la extracción | `evidencias/exactitud_extraccion.csv` | 8 |

## Decisiones tomadas (para el informe)

- **Fuente OCDS:** OCP Data Registry, publicación 135, réplica mensual del portal del OECE (última recolección: 4/10/2026). El portal del OECE y el SEACE bloquean las descargas desde IP de centros de datos. Licencia CC BY 4.0.
- **Periodo:** buena pro del 1/1/2023 al 31/12/2025 (`config/rutas.yaml`). Las adjudicaciones de 2026 quedan fuera porque el año está incompleto.
- **Grano de silver:** una adjudicación (award) a un proveedor. Monto = `awards[].value.amount`.
- **Rubro:** segmento UNSPSC (2 dígitos) del primer ítem adjudicado: 42 clases con al menos 200 ejemplos.
- **Padrón de servicio en el release:** sin nombres; incluye los RUC que no son 10 de todo el país, los RUC 10 domiciliados en La Libertad y todos los ganadores del histórico. Pasa de 750 MB a 22 MB.
- **UIT 2026:** S/ 5 500 (D. S. N.º 301-2025-EF); umbral de garantía: 50 UIT = S/ 275 000.
