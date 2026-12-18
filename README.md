# LaSalle Investing — RA1 (Market Data Lake)

**Alumno:** Ivan Vallejo  
**Repositorio:** `https://github.com/IvanVallejo-git/lasalle-investing-starter` (fork de `ericbellet/lasalle-investing-starter`)

---

## 1. Configuración y entorno

* **Universo de instrumentos (`config.toml`):** 10 acciones (`AAPL`, `MSFT`, `NVDA`, `META`, `GOOGL`, `AMZN`, `TSLA`, `JPM`, `V` —Visa—, `NFLX`), con granularidad **diaria** en el rango histórico del **1 de abril al 22 de octubre de 2026** (`2026-04-01` a `2026-10-22`, 1.420 filas en el snapshot)
* **Instalación y arranque local (Windows / PowerShell):**
  ```powershell
  uv sync --locked --python 3.11
  uv run python publish.py
  uv run python -m uvicorn app:app --reload
  ```
* **API local:** `http://127.0.0.1:8000/api/predictions` (devuelve 9 selecciones: Top 3 con `rank` 1, 2 y 3 para `1W`, `1M` y `3M`, manteniendo el mismo `generated_at` entre consultas consecutivas y tras reiniciar)

---

## 2. Capas, diccionario de datos y artefactos trabajados

* **`lake/raw/yahoo/<descarga>/`:** ficheros JSON por ticker y `manifest.json` (por ejemplo, en `lake/raw/yahoo/20261023T182525773928Z/`)
* **`clean/` y `curated/`:** datos normalizados y tablas de características (`features.parquet`, `features.csv`) generadas por el proceso ETL
* **`reports/`:** `reports/quality.json` y `reports/selection.json` junto a los artefactos
* **`artifacts/predictions.json`:** artefacto servido por la API (`GET /api/predictions`) con `"student": "Ivan Vallejo"`, `"generated_at"` con fecha y zona horaria, y 9 elementos en `"predictions"` (3 de `1W`, 3 de `1M` y 3 de `3M`)

### Diccionario de datos (`raw` → `clean`)

| Campo en `clean` (`prices.csv`) | Origen en `raw` (`AAPL.json`) | Tipo original → Tipo limpio | Transformación realizada |
| :--- | :--- | :--- | :--- |
| `ticker` | `chart.result[0].meta.symbol` | `string` → `string` | Símbolo del instrumento en cada fila diaria |
| `date` | `chart.result[0].timestamp[i]` | `int` (Unix epoch, s) → `date` (`YYYY-MM-DD`) | Conversión de timestamp a fecha ISO |
| `close` | `chart.result[0].indicators.quote[0].close[i]` | `float` → `float` | Precio de cierre emparejado por índice `i`, manteniendo la moneda original (`USD` en `meta.currency`)

---

## 3. ETL con PySpark y pruebas de validación

Ejecución del ETL con Docker:

```powershell
docker compose run --rm etl
```

### Prueba 1: detección de cambio en `raw`
Al ejecutar `docker compose run --rm etl` con un directorio de prueba alterado (`lake/raw/yahoo/20261217_test_future`) sin actualizar su `sha256` en el manifiesto, se detiene con `ValueError: El raw ha cambiado: /workspace/lake/raw/yahoo/20261217_test_future/AAPL.json`.

> ![alt text](imgs-readme/image.png)

### Prueba 2: detección de fechas futuras (`ValueError: Fechas futuras detectadas.`)
1. Crear un directorio de prueba copiando el snapshot original:
   ```powershell
   New-Item -ItemType Directory -Force -Path lake\raw\yahoo\20261217_test_future | Out-Null
   Copy-Item -Path lake\raw\yahoo\20261023T182525773928Z\* -Destination lake\raw\yahoo\20261217_test_future -Recurse -Force
   ```
2. Modificar un timestamp en `AAPL.json` por uno futuro (por ejemplo `1893456000`, `2030-01-01`) y calcular el nuevo hash SHA-256:
   ```powershell
   (Get-FileHash lake\raw\yahoo\20261217_test_future\AAPL.json -Algorithm SHA256).Hash.ToLower()
   ```
   *(Hash obtenido: `2f786198b23fc5c59400b0ec95339de1cb6952f8d56107597dc12c0494d33d1f`)*
3. Sustituir el `sha256` de `AAPL.json` dentro del `manifest.json` de `20261217_test_future`.
4. Ejecutar `docker compose run --rm etl` y comprobar que salta `ValueError: Fechas futuras detectadas.`.

> ![alt text](imgs-readme/image-1.png)

5. Reejecución limpia tras la prueba: `{"engine": "pyspark", "prices": 1420, "companies": 10, "parquet_reread": 1420}`.

> ![alt text](imgs-readme/image-2.png)

---

## 4. Investigación de fuentes alternativas

El snapshot inicial incluido en el repositorio (`lake/raw/yahoo/20261023T182525773928Z/`, con 1.420 cierres diarios de diez empresas del 1 de abril al 22 de octubre de 2026) permite arrancar sin descargar datos. Para continuar o ampliar el proyecto se han comparado dos proveedores reales:

### Comparación de alternativas

| Criterio | Twelve Data | Alpha Vantage |
| :--- | :--- | :--- |
| **Tipo de dato** | Series temporales OHLCV (`time_series`), cotizaciones, precios y más de 100 indicadores técnicos en JSON/CSV | Series temporales de precios, indicadores técnicos y estados financieros |
| **Cobertura de empresas** | Cubre acciones de EE. UU. (`AAPL`, `MSFT`, `NVDA`, `META`, `GOOGL`, `AMZN`, `TSLA`, `JPM`, `V`, `NFLX`), ETFs, forex y cripto en múltiples mercados | Cubre acciones y conjuntos de datos financieros, con restricciones de profundidad o endpoints según plan |
| **Histórico y frecuencia** | Intervalos desde intradía hasta diario (`1day`) y mensual; el plan gratuito Basic aplica límites frente a planes de pago | Frecuencia diaria y otros intervalos; los parámetros o la profundidad histórica pueden estar limitados en la clave gratuita |
| **Fechas de publicación** | Actualización diaria al cierre / con retardo en plan gratuito (menor latencia o tiempo real en planes superiores) | Actualización diaria tras el cierre de mercado; los planes de pago amplían límites y eliminan el tope diario |
| **Autenticación** | Clave de API (`apikey`) | Clave de API (`apikey`) |
| **Cuotas y condiciones de uso** | Plan gratuito Basic ($0/mes): 8 créditos/minuto y 800 créditos/día; orientado a evaluación y uso interno, no a uso comercial | Plan gratuito estándar: 25 peticiones/día; los planes de pago elevan el límite y eliminan el tope diario |
| **Facilidad de descarga** | API REST sencilla mediante parámetros HTTP con respuesta JSON/CSV | API REST sencilla mediante parámetros (`function`, `symbol`, `apikey`) |
| **Enlace oficial** | https://twelvedata.com/pricing | https://www.alphavantage.co/ |

### Justificación de la elección

La opción elegida es **Twelve Data** (plan gratuito Basic):

* **Cuota diaria:** 800 créditos/día (frente a 25 peticiones/día en el plan gratuito estándar de Alpha Vantage).
* **Formato y endpoints:** respuesta estructurada en JSON/CSV desde su endpoint REST para series temporales (`time_series`, `interval=1day`).

### Comprobaciones realizadas en Twelve Data

* **Fecha de comprobación:** `2026-12-17`
* **Endpoint de prueba:** `https://api.twelvedata.com/time_series?symbol=AAPL&interval=1day&outputsize=5&apikey=TU_API_KEY` *(sin incluir API keys reales)*

> ![alt text](imgs-readme/image-3.png)

> ![alt text](imgs-readme/image-4.png)

### Integración con los datos y tablas existentes

1. Guardar descargas en su propia ruta (`lake/raw/twelvedata/<descarga>/<TICKER>.json` y su `manifest.json`) sin modificar `lake/raw/yahoo/20261023T182525773928Z/`.
2. Extraer `ticker`, `date` y `close` conservando la moneda original y aplicando las validaciones de nulos, duplicados `(ticker, date)` y fechas futuras.
3. Actualizar `lake/clean/prices` particionado por `year` y `month`, regenerar `lake/curated/features`, `lake/curated/features.csv` y `reports/quality.json` con PySpark, y ejecutar `publish.py` para actualizar `artifacts/predictions.json`.

---

## 5. Comprobación de la API y pruebas con túneles

### Revisión de artefactos y Swagger (`http://127.0.0.1:8000/docs`)

* Comprobación de `artifacts/predictions.json` (`"student": "Ivan Vallejo"`, `"generated_at": "2026-12-17T18:03:04.303518+00:00"` y 9 elementos en `"predictions"`) y presencia de `reports/quality.json` y `reports/selection.json`.
* Ejecución de `uv run python -m uvicorn app:app --reload` y dos llamadas consecutivas a `GET /api/predictions` desde Swagger comprobando que `generated_at` permanece igual (`2026-12-17T18:03:04.303518+00:00`).

> ![alt text](imgs-readme/image-5.png)