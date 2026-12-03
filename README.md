# Sistema Predictivo Big Data

## Sistema predictivo basado en Big Data para el soporte de la vigilancia epidemiológica de infecciones respiratorias agudas y malaria en La Libertad

Proyecto académico (UPAO, Big Data y Analítica de Datos) que procesa de forma incremental datos epidemiológicos y meteorológicos con Apache Spark, entrena modelos con Spark MLlib y publica los resultados en dashboards de Power BI, como soporte a la vigilancia epidemiológica en el departamento de La Libertad, Perú.

---

## 1. Descripción del proyecto

El sistema integra información histórica de:

* **Infecciones Respiratorias Agudas (IRA)** - MINSA.
* **Malaria** - MINSA.
* **Variables meteorológicas (temperatura y precipitación en V2)** - SENAMHI.

El periodo común de análisis es **2015 – 30/06/2024** y la unidad de integración es **Ubigeo (String 6 dígitos con padding) + Año + Semana epidemiológica**. En el flujo local, Silver escribe particiones por año. En el flujo semanal IRA V2, el operador carga un CSV versionado y la corrida reconstruye Silver y Gold desde el histórico autorizado y los lotes publicados. Bronze registra el SHA-256 de cada lote y Serving publica los resultados en PostgreSQL para su consulta desde Power BI.

El objetivo del Random Forest es pronosticar los casos de IRA en menores de cinco años para la semana epidemiológica siguiente. Malaria mantiene su propio flujo de vigilancia histórica descriptiva y su publicación independiente.

---

## 2. Fuentes de datos

| Fuente | Entidad | Contenido | Periodo |
|---|---|---|---|
| **IRA** | MINSA | Episodios de IRA y neumonía por distrito y semana epidemiológica, grupos de edad y defunciones | 2000–2024 |
| **Malaria** | MINSA | Registros individuales de casos (diagnósticos B50 y B51): ubicación, año, semana, edad y sexo | 2009–2024 (La Libertad llega hasta 2022) |
| **SENAMHI** | SENAMHI | Observaciones meteorológicas por estación. V2 usa fecha, estación, temperaturas y precipitación de la referencia diaria | Referencia histórica del proyecto a partir de 2015. El corte de IRA y el alcance del archivo climático se verifican por separado |

*Los datos crudos no se suben al control de versiones (ver `data/README.md`).*

El proyecto atribuye a MINSA el extracto IRA local. La publicación agregada del CDC no acredita la revisión exacta de ese archivo. Consulta los diccionarios de [IRA](docs/diccionario_datos/diccionario_ira.md), [malaria](docs/diccionario_datos/diccionario_malaria.md) y [SENAMHI](docs/diccionario_datos/diccionario_senamhi.md).

### Contrato del CSV semanal IRA

Enviar CSV UTF-8 con separador `;`, una única semana, una fila por UBIGEO de La Libertad y conteos enteros no negativos. Conservar el orden original:

```text
Departamento;Provincia;Distrito;Ano;Semana_Epidemiologica;Codigo_Departamento;Codigo_Ubigeo;IRA_menores_2_meses;IRA_2_a_11_meses;IRA_1_a_4_anos;Neumonia_menores_2_meses;Neumonia_2_a_11_meses;Neumonia_1_a_4_anos;Defunciones
```

El manifiesto local `data/lotes_demo/ira_2024_se26/manifiesto_IRA_2024_SE26.json` registra procedencia, conteos y hashes del lote parcial y la cuarentena. Distribuir los archivos por los canales autorizados del proyecto descritos en la [guía de datos](data/README.md).

---

## 3. Arquitectura Medallion

Arquitectura de datos sobre Apache Spark, compatible con almacenamiento local y Amazon Web Services (Amazon S3 vía `s3://`, Amazon EMR sobre EC2 en YARN y Amazon RDS PostgreSQL). La tabla conserva las rutas del flujo general. Los destinos aislados de IRA V2 se detallan a continuación.

| Capa | Carpeta local | Prefijo en Amazon S3 | Contenido y Transformaciones |
|---|---|---|---|
| **Bronze** | `data/raw/` | `s3://<bucket>/bronze/` | Lotes CSV crudos sin alterar, particionados localmente por `fecha_ingesta=YYYY-MM-DD` y almacenados por SHA-256 en AWS, con verificación de hash criptográfico SHA-256 (en tabla `lotes` de Amazon RDS o archivo local). |
| **Silver** | `data/processed/` | `s3://<bucket>/silver/` | Datos limpios, tipados estrictos en PySpark, filtrados para La Libertad (13), deduplicados por clave de negocio y guardados en **Parquet particionado por Año** (escritura dinámica de particiones). |
| **Gold** | `data/curated/` | `s3://<bucket>/gold/` | Esquema dimensional (`dim_ubigeo`, `dim_tiempo`, `fact_vigilancia_clima`) y dataset analítico con **variables rezagadas (lags de 1 a 3 semanas)**, deltas y medias móviles. |
| **Modelado** | `results/modelos/` | `s3://<bucket>/modelos/` | Pipeline de PySpark MLlib (Random Forest / GBT / Regresión Lineal) evaluado frente a un **baseline de persistencia** ($y_t = y_{t-1}$) con métricas RMSE, MAE y $R^2$. |
| **Serving** | `src/serving/` | `Amazon RDS (PostgreSQL)` | Esquema relacional y carga idempotente a PostgreSQL para tableros analíticos y auditoría de lotes. |

### Flujo semanal IRA V2

```text
Carga semanal manual a S3 → Lambda → step EMR sobre EC2 (Spark/YARN, modo client)
                          → Bronze por SHA-256 → Silver → Gold dimensional
                          → Random Forest t+1 y evaluación → S3 y RDS PostgreSQL
                                                          → Power BI Desktop (Importar)
```

AWS CLI y Boto3 gestionan la entrada y el despacho. PySpark procesa los datos y Spark MLlib entrena el modelo con rezagos por semana calendario y datos disponibles hasta el corte. En V2, Spark escribe en HDFS y el driver publica en S3 por corrida, comprueba el inventario, reabre los Parquet para verificar esquema y conteos y recarga el modelo. El código se publica en `scripts/ira-evento-v2/`. Los datos y la base de Serving conservan el aislamiento `ira-evento-v1/` e `ira_evento_v1`. La [arquitectura de despliegue](docs/arquitectura/despliegue_aws_powerbi.drawio) y la [publicación independiente de malaria](docs/arquitectura/despliegue_malaria_aws.md) describen los otros componentes del proyecto.

---

## 4. Estructura del repositorio

```text
Sistema_Predictivo_Big_Data/
├── README.md
├── CONTRIBUTING.md
├── requirements.txt
├── .env.example
├── lambda_function.py       # Eventos S3 y despacho de steps EMR
├── infra/                   # Bootstrap, empaquetado, permisos IAM, SQL y guías AWS
├── scripts/                 # Artefactos de despliegue versionados
├── demo/                    # Demostración local con datos sintéticos
├── .github/                 # CI con GitHub Actions, plantilla de PR e issues
├── data/                    # Almacenamiento Medallion local (ignorado por git)
│   ├── raw/                 # Bronze: ira/ malaria/ senamhi/ (particionado por fecha_ingesta)
│   ├── processed/           # Silver: ira/ malaria/ senamhi/ (Parquet particionado por Ano)
│   ├── curated/             # Gold: epidemiologia_clima/ (dim_ubigeo, dim_tiempo, fact_vigilancia, features_ml)
│   └── control/             # batch_control.json (auditoría local de lotes por SHA-256)
├── src/
│   ├── common/              # Configuración local/AWS (.env), sesión Spark, geo_utils, epi_utils y logger
│   ├── ingestion/           # BatchControlManager (JSON local o tabla lotes Amazon RDS), SHA-256 e ingesta cruda a Bronze
│   ├── preprocessing/       # Limpieza en PySpark, filtro La Libertad (13), bandeo de celda pequeña y Parquet Silver
│   ├── integration/         # Agregación semanal, lags temporales 1-3 semanas y modelo dimensional Gold
│   ├── modeling/            # Pipeline MLlib, evaluación frente a persistencia, entrenamiento e inferencia
│   ├── serving/             # schema.sql DDL (tablas Gold + lotes) y carga a PostgreSQL
│   ├── orchestration/       # Orquestadores generales, IRA V2 y vigilancia de malaria
│   └── mapreduce/           # Scripts de referencia académica inicial
├── powerbi/                 # Informe Power BI y guías de conexión con PostgreSQL
├── notebooks/               # Exploración interactiva de datos y gráficos
├── docs/                    # Diccionario de datos, arquitectura y evidencias
├── tests/                   # Suite de pruebas unitarias ejecutables con pytest o unittest
└── results/                 # Modelos serializados (.parquet/.ml) y métricas de evaluación (.json)
```

---

## 5. Guía Paso a Paso para Probar el Sistema en Modo Local (Windows y VS Code)

Sigue esta secuencia detallada para comprobar de inicio a fin el funcionamiento del sistema en tu propia computadora con Windows antes de conectarlo a la nube de AWS.

---

### Requisitos Previos en Windows
1. **Visual Studio Code**: Descargado e instalado.
2. **Python (64-bit)**: Versión 3.10, 3.11 o 3.12 instalada. Verifica abriendo una terminal de PowerShell y ejecutando:
   ```powershell
   python --version
   ```
   *(Asegúrate de que Python esté agregado a las variables de entorno PATH).*
3. **Java JDK 11 o 17**: Requerido por Apache Spark para las capas Silver, Gold y Modelado.
   * Recomendado: [Eclipse Adoptium Temurin JDK 11 o 17](https://adoptium.net/temurin/releases/).
   * Verifica ejecutando en tu terminal:
     ```powershell
     java -version
     ```
   * Si no tienes configurada la variable `JAVA_HOME`, agrégala en Windows o ejecútalo en la sesión de PowerShell:
     ```powershell
     $env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.x.x-hotspot"
     ```
4. **Extensiones recomendadas en VS Code**:
   * *Python* y *Pylance* (Microsoft).

> [!IMPORTANT]
> **Aviso Importante sobre Rutas con Caracteres Especiales (`&`) en Windows:**
> Si la ruta donde tienes tu proyecto contiene el carácter `&` (por ejemplo: `D:\VII & VIII CICLO UPAO\...`), el comando interno de Windows `cmd.exe` (utilizado por los scripts de Apache Spark `spark-class2.cmd`) interpreta el `&` como un separador de comandos, arrojando el error:
> `""D:\VII" no se reconoce como un comando interno o externo"`.
>
> **Solución rápida y limpia (sin mover tus archivos):**
> Crea una unidad virtual temporal en Windows con el comando `subst`:
> ```powershell
> subst S: "D:\VII & VIII CICLO UPAO\BIG DATA\SISTEMA\Sistema_Predictivo_Big_Data"
> cd S:\
> ```
> O bien abre directamente la carpeta `S:\` desde VS Code (`File` -> `Open Folder` -> `S:\`). Esto evita que el carácter `&` se interprete como separador en la ruta que recibe Spark.
> *(Para desmontar la unidad cuando termines: `subst S: /D`).*

---

### Paso 1: Abrir el Proyecto en VS Code
1. Abre **Visual Studio Code**.
2. Ve al menú superior: `File` -> `Open Folder...` (o `Archivo` -> `Abrir carpeta...`).
3. Selecciona la carpeta del proyecto (o la unidad `S:\` si usas la solución anterior).

---

### Paso 2: Abrir una Terminal Integrada de PowerShell
En VS Code, presiona ``Ctrl + ` `` (Ctrl + acento grave) o ve a `Terminal` -> `New Terminal`.
Asegúrate de que la terminal sea de **PowerShell**.

---

### Paso 3: Crear y Activar el Entorno Virtual de Python
En la terminal de PowerShell, ejecuta:

```powershell
python -m venv venv
```

Si al intentar activar el entorno PowerShell te muestra el error:
*`"la ejecución de scripts está deshabilitada en este sistema"`*, habilita la ejecución para tu sesión actual:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

Ahora activa el entorno virtual:

```powershell
.\venv\Scripts\Activate.ps1
```

Verás el prefijo `(venv)` al inicio de la línea de comandos de tu terminal.

---

### Paso 4: Seleccionar el Intérprete de Python en VS Code
1. Presiona `Ctrl + Shift + P` en VS Code para abrir la paleta de comandos.
2. Escribe y selecciona: `Python: Select Interpreter`.
3. Selecciona el intérprete del entorno virtual:
   ```text
   .\venv\Scripts\python.exe
   ```

---

### Paso 5: Instalar las Dependencias
Con el entorno `(venv)` activado, actualiza `pip` e instala las dependencias del archivo `requirements.txt`:

```powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

---

### Paso 6: Configurar Variables de Entorno para Modo Local (`.env`)
El proyecto incluye la plantilla `.env.example`. Crea tu archivo `.env` ejecutando:

```powershell
Copy-Item .env.example .env
```

Abre el archivo `.env` en VS Code y confirma que la primera línea tenga:
```ini
PIPELINE_ENV=local
```
*(En modo `local`, el pipeline no requiere credenciales de AWS ni conectarse a internet; procesa todo en las carpetas de tu disco).*

---

### Paso 7: Prueba 1 - Ejecutar las Pruebas Unitarias Automatizadas
Ejecuta la suite completa de pruebas para verificar que toda la lógica de hashing, geografía, epidemiología y configuración funcione correctamente:

```powershell
python -m unittest discover -s tests -p "test_*.py" -v
```

En Windows, `requirements.txt` instala PySpark 3.5.9, que corrige el cierre inesperado de los workers con Python 3.12. Si Spark detecta la ruta original al usar la unidad `S:\`, configura `SPARK_HOME=S:/venv/Lib/site-packages/pyspark` y `PYSPARK_PYTHON=S:/venv/Scripts/python.exe` en `.env`.

Las pruebas de Spark ejecutan transformaciones en memoria. Para leer y escribir Parquet en Windows, coloca `winutils.exe` y `hadoop.dll` en `hadoop/bin/` y define `HADOOP_HOME=hadoop` en `.env`. Se comprobó la compatibilidad con PySpark 3.5.9 usando los binarios 3.3.5 que instala la [CI de .NET for Apache Spark](https://github.com/dotnet/spark/blob/main/azure-pipelines-pr.yml). La sesión agrega `hadoop/bin/` a la ruta de bibliotecas de la JVM al iniciar, y Git ignora ambos binarios.

*(O `pytest -q` si prefieres el reporte resumido de pytest).*

**Qué valida esta prueba:**
* **Criptografía:** Generación determinista y exacta del hash SHA-256 para archivos crudos.
* **Geografía:** Normalización y padding a 6 dígitos de Ubigeos, identificando correctamente el departamento 13 (La Libertad).
* **Epidemiología:** Reglas de asignación de semanas epidemiológicas de MINSA/SENAMHI según estándar internacional.
* **Serving y Mocks AWS:** Esquema relacional DDL (tablas dimensionales y tabla `lotes`), y mocks para Boto3 y PostgreSQL.

**Ejemplo de salida de la suite original:**
```text
Ran 34 tests ... OK (skipped=5)
```
*(En esa ejecución, las cinco omisiones correspondían a pruebas de integración de PySpark que requerían Java. El número de pruebas y omisiones de la revisión actual puede variar).*

---

### Paso 8: Prueba 2 - Ingesta Cruda Bronze y Verificación de Idempotencia (SHA-256)
Ejecuta la primera fase del pipeline para ingerir los datasets crudos hacia la capa Bronze:

```powershell
python -m src.orchestration.run_pipeline --ingest
```

**Qué sucede durante la ejecución:**
1. El sistema lee los archivos CSV fuente en `data/processed/` o `data/raw/`.
2. Calcula el hash criptográfico SHA-256 de cada dataset.
3. Copia los archivos a la partición Bronze correspondiente:
   * `data/raw/ira/fecha_ingesta=YYYY-MM-DD/`
   * `data/raw/senamhi/fecha_ingesta=YYYY-MM-DD/`
4. Registra los metadatos y el hash en el archivo de auditoría local `data/control/batch_control.json`. Para malaria, consulta el [orquestador independiente](docs/arquitectura/despliegue_malaria_aws.md).

**Demostración de Idempotencia (Detección de Duplicados):**
Vuelve a ejecutar exactamente el mismo comando:
```powershell
python -m src.orchestration.run_pipeline --ingest
```
Verás que el sistema detecta que los hashes SHA-256 ya fueron registrados y emite mensajes informativos:
> `El archivo ya fue ingerido y procesado previamente con hash SHA-256... Omitiendo carga (SKIPPED_DUPLICATE).`
Esto demuestra que el pipeline es idempotente: no duplica datos ni corrompe el historial si un lote se reenvía por error.

*(Si en algún momento deseas forzar la reingesta, puedes añadir la bandera `--force`: `python -m src.orchestration.run_pipeline --ingest --force`).*

---

### Paso 9: Prueba 3 - Limpieza y Capa Silver en PySpark
Ejecuta la limpieza, tipado estricto y deduplicación con Apache Spark:

```powershell
python -m src.orchestration.run_pipeline --silver
```

**Qué realiza esta etapa:**
* Filtra estrictamente los registros correspondientes al departamento de La Libertad (código Ubigeo que inicia en `13`).
* Aplica el rango de tiempo del periodo común (2015 al 30/06/2024).
* Aplica la regla de protección de celdas pequeñas para privacidad en salud pública.
* Escribe los datos limpios en formato **Parquet particionado por año (`Ano=YYYY`)** usando sobreescritura dinámica de particiones.
* **Dónde verificar:** Revisa las carpetas creadas en `data/processed/ira/` y `data/processed/senamhi/`.

---

### Paso 10: Prueba 4 - Integración Dimensional y Lags Temporales (Capa Gold)
Ejecuta la consolidación analítica y de ingeniería de características:

```powershell
python -m src.orchestration.run_pipeline --gold
```

**Qué realiza esta etapa:**
1. Agrega las observaciones climáticas diarias de SENAMHI (temperatura y precipitación) por año y semana epidemiológica a escala departamental.
2. Calcula variables con rezago temporal (*lags* de 1 a 3 semanas) para temperatura media, precipitación y casos de IRA previos, capturando el retardo biológico de incubación y transmisión.
3. Genera las tablas del modelo dimensional en estrella: `dim_ubigeo`, `dim_tiempo`, `fact_vigilancia` y el dataset consolidado de modelado `features_ml`.
* **Dónde verificar:** Revisa los directorios Parquet generados en `data/curated/epidemiologia_clima/`.

---

### Paso 11: Prueba 5 - Modelado Predictivo con Spark MLlib vs Baseline
Ejecuta el entrenamiento e inferencia predictiva:

```powershell
python -m src.orchestration.run_pipeline --model
```

**Qué realiza esta etapa:**
1. Divide el dataset respetando la serie temporal: Entrenamiento (2015 a 2022) y Evaluación/Prueba (2023 a 2024).
2. Entrena un modelo predictivo con Spark MLlib (Random Forest Regressor) para estimar los casos semanales de IRA.
3. Compara objetivamente las métricas de error (**RMSE, MAE y $R^2$**) del modelo frente a un **baseline de persistencia** ($y_t = y_{t-1}$).
4. Serializa el pipeline entrenado y guarda las predicciones con sus residuos.

* **Dónde verificar:**
  * Métricas de evaluación: Abre el archivo JSON `results/estadisticas/metricas_evaluacion.json`.
  * Modelo exportado: Revisa la carpeta `results/modelos/rf_ira_model/`.

### Carga de Serving en PostgreSQL

Con las tablas Gold y las predicciones generadas, ejecuta:

```powershell
python -m src.orchestration.run_pipeline --serving
```

Serving obtiene `tiempo_id` de `dim_tiempo` por año y semana epidemiológica. Cada tabla se carga en una transacción. Al repetir la carga, PostgreSQL conserva las filas existentes por su clave única e inserta las pendientes. Un error en cualquier tabla devuelve un código de salida distinto de cero.

En modo local, Serving lee las predicciones desde `results/estadisticas/predicciones_vigilancia`. En modo AWS, modelado y Serving usan `s3://<S3_BUCKET>/gold/epidemiologia_clima/predicciones_vigilancia`.

Consulta la [preparación de dependencias, paquete y configuración para EMR](infra/README.md).

---

### Paso 12: Prueba 6 - Ejecución Integral de Inicio a Fin
Si deseas ejecutar todas las fases anteriores de forma continua en una sola ejecución local:

```powershell
python -m src.orchestration.run_pipeline --all
```

---

### Paso 13: Solución de Problemas Comunes en Windows

* **Error `""D:\VII" no se reconoce como un comando interno o externo"` al ejecutar PySpark:**
  *Causa:* La ruta de tu carpeta contiene el símbolo `&`.
  *Solución:* Monta la unidad virtual limpia ejecutando en PowerShell:
  ```powershell
  subst S: "D:\VII & VIII CICLO UPAO\BIG DATA\SISTEMA\Sistema_Predictivo_Big_Data"
  cd S:\
  ```
  Y vuelve a correr el comando desde `S:\`.
* **Error `JAVA_HOME is not set` o `Java gateway process exited before sending its port number`:**
  *Causa:* Falta instalar Java JDK o definir la variable `JAVA_HOME`.
  *Solución:* Instala JDK 11 o 17 (Eclipse Adoptium) y define la variable en tu terminal:
  ```powershell
  $env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.x.x-hotspot"
  ```
* **Error `No se puede cargar el archivo Activate.ps1 porque la ejecución de scripts está deshabilitada`:**
  *Causa:* Restricción de políticas de seguridad por defecto de Windows PowerShell.
  *Solución:* Ejecuta una sola vez en PowerShell:
  ```powershell
  Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
  ```
* **Reiniciar datos locales de prueba para volver a empezar desde cero:**
  En una copia de trabajo con datos descartables, puedes limpiar las salidas de pruebas locales antes de repetir la ingesta. Conserva los extractos originales fuera de las rutas que elimina el comando:
  ```powershell
  Remove-Item -Recurse -Force data\raw\*\fecha_ingesta=* -ErrorAction SilentlyContinue
  Remove-Item data\control\batch_control.json -ErrorAction SilentlyContinue
  ```

---

## 6. Dónde Consultar y Visualizar los Resultados

1. **Auditoría e Idempotencia:**
   * **Modo Local:** Abre `data/control/batch_control.json` para ver el historial de lotes procesados con sus hashes SHA-256.
   * **Modo AWS:** Consulta la tabla `lotes` en Amazon RDS PostgreSQL para auditoría centralizada.
2. **Datasets en Parquet:**
   * Capa Silver: `data/processed/` (flujo general en AWS: `s3://<bucket>/silver/`)
   * Capa Gold: `data/curated/epidemiologia_clima/` (o `s3://<bucket>/gold/`)
3. **Métricas de Evaluación de Machine Learning:**
   * Abre `results/estadisticas/metricas_evaluacion.json` para consultar los valores exactos de RMSE, MAE y $R^2$ del modelo frente al baseline de persistencia.
4. **Modelos Persistidos:**
   * Consulta `results/modelos/rf_ira_model/` (o `s3://<bucket>/modelos/rf_ira_model/`) para ver el pipeline serializado de Spark MLlib para inferencia.
5. **Visualización en Power BI Desktop:**
   * Abre **Power BI Desktop**.
   * Conéctate directamente a Amazon RDS PostgreSQL (puerto `5432` vía VPN o Security Group autorizado) o a PostgreSQL local.
   * Consulta [`powerbi/README.md`](powerbi/README.md) para revisar las páginas de Vigilancia, Estado del Pipeline y Predicciones ML. La copia en modo Importar se actualiza manualmente.

### Resultados históricos y ejecución V2

| Indicador | Histórico documentado en el informe | V2 comunicada por el equipo |
|---|---|---|
| Observación 2024 SE 26 | **1.604 casos**, **74 distritos** | **1.416 casos**, **70 distritos**, **9 filas** en cuarentena, archivo `IRA_2024_SE26.csv` |
| Gold y publicación | Evaluación histórica de la corrección `33090e9` en `test/gold-sin-fuga` | **36.861 registros Gold**, **84 distritos históricos**, **497 registros temporales**, **1 lote publicado** y **1 evaluación** |
| Pronóstico y tiempo de ejecución | Evaluación histórica de la corrección de fuga del objetivo | **69 predicciones para 2024 SE 27**, EMR **COMPLETED**, PostgreSQL **PUBLISHED**, aproximadamente **96 s** de step, sin aprovisionamiento |
| RF, RMSE / MAE / R² | **11.9084 / 6.8115 / 0.6378** | **12.5593 / 7.2138 / 0.6168** |
| Persistencia, RMSE / MAE / R² | **13.5388 / 7.2547 / 0.5318** | **14.1697 / 7.8341 / 0.5123** |

El manifiesto permite verificar el lote parcial local. El estado y las métricas V2 proceden de la ejecución comunicada por el equipo. El esquema denomina `r2` y `baseline_r2` a las métricas R². Presentar los dos resultados por separado, ya que corresponden a evaluaciones con cortes, cobertura y predictores distintos.

### Actualizar Power BI y comparar semanas

1. Abrir una **copia de trabajo** del PBIX existente con la VPN conectada. En **Transformar datos → Administrar parámetros**, revisar `PostgresServidor` y `PostgresBaseDatos`. Usar el endpoint privado, `ira_evento_v1` y un rol de lectura para los datos IRA de la demo. Mantener malaria en su origen publicado independiente.
2. Revisar los orígenes efectivos. El PBIX local tiene visuales de evidencia Bronze y lotes operativos. La [guía Power BI](powerbi/README.md) también describe una copia anterior con fuentes JSON y cómo migrarlas a PostgreSQL conservando nombres y tipos. Para reproducir las métricas de la corrida publicada, filtrar por el `published_run_id` validado en SQL. La fecha más reciente por sí sola puede seleccionar una evaluación de un intento que aún no publicó.
3. Pulsar **Cerrar y aplicar** y **Actualizar** manualmente. En vigilancia usar **2024 SE 26** y en predicción **2024 SE 27**. Comparar las tarjetas y tablas con SQL. [Modo Importar en Power BI Desktop](https://learn.microsoft.com/en-us/power-bi/connect-data/desktop-use-directquery)

**Semanas sucesivas.** Serving conserva observaciones y pronósticos por `(ubigeo, tiempo_id)`. Una nueva semana objetivo usa otra clave. Las reemisiones o correcciones de la misma clave conservan el primer valor con el `ON CONFLICT DO NOTHING` actual. La tabla de predicciones carece de `run_id` y no guarda varias versiones del mismo distrito y semana. La llegada de una observación nueva tampoco actualiza automáticamente el valor real ni el residuo del pronóstico anterior.

La inspección del diseño del PBIX confirmó segmentadores de año y semana, una tarjeta **Total Predicciones** y un gráfico de casos predichos y reales agrupado por año. Para mostrar un único horizonte, seleccionar su año y semana. Falta verificar las expresiones DAX y el comportamiento de tarjetas y totales con dos semanas publicadas.

---

## 7. Despliegue en la Nube (Amazon Web Services - AWS)

El flujo general de Amazon EMR está documentado en [infra/README.md](infra/README.md). Con su configuración y paquete propios, el orquestador general permite el despacho mediante `python -m src.orchestration.run_pipeline --emr`. Para la demostración semanal se usa el flujo automatizado IRA V2. V2 completó EMR y publicó en PostgreSQL mediante la reproducción del evento S3 original invocando Lambda. La primera carga directa de un CSV nuevo con V2 sigue pendiente de una validación integral.

### Despliegue de IRA V2

#### Preparación inicial

1. Configurar AWS CLI v2 con un perfil autorizado en `us-east-1`, Bash, Python 3 para replay, y `psql`, CA de RDS y Client VPN para verificar Serving. Power BI Desktop se usa para la visualización. El bucket `sistema-predictivo-bigdata-lalibertad` debe tener versionado `Enabled`. EMR necesita conectividad hacia RDS, S3, SSM, la CA oficial y las fuentes de dependencias.
2. Preparar las referencias Silver autorizadas en `ira-evento-v1/referencia/ira/` y `ira-evento-v1/referencia/senamhi/`. Para publicar SE 26 por primera vez, se necesita histórico IRA al menos hasta 2024 SE 25. V2 toma las semanas previas a la primera configurada y agrega los lotes publicados de su entorno.
3. En la base aislada recién provisionada, el rol de migración aplica los SQL desde la raíz del repositorio. El rol de trabajo es `ira_evento_worker`.

   ```bash
   psql -X -v ON_ERROR_STOP=1 -d ira_evento_v1 -f src/serving/schema.sql
   psql -X -v ON_ERROR_STOP=1 -d ira_evento_v1 -f infra/ira_evento_postgres.sql
   ```

4. Publicar juntos `run_pipeline.py`, `src.zip`, `requirements.txt` e `install_emr_dependencies.sh` de la misma revisión y desplegar `lambda.zip`. La [guía V2](infra/ira_evento_v2_aws.md#publicar-código-y-permisos) contiene los comandos exactos de publicación condicional, actualización de Lambda y espera. El [empaquetador](infra/package_emr.py) genera el ZIP de Spark desde la revisión de trabajo.
5. Aplicar al rol EC2 [la política de datos aislada](infra/ira_evento_emr_policy.json) y [la política de lectura V2](infra/ira_evento_v2_emr_read_policy.json). Mantener los permisos operativos del clúster. Autorizar `ssm:GetParameter` sobre `/bigdata/ira-evento-v1/postgres-password` y `kms:Decrypt` en la clave cuando corresponda. El bootstrap obtiene la contraseña de ese SecureString, descarga la CA oficial y verifica RDS con `verify-full`. Mantener secretos, perfiles de VPN y archivos privados fuera de Git y de los argumentos del step.

#### Configuración del clúster usado en la ejecución exitosa

| Campo | Configuración conocida |
|---|---|
| Nombre, región, etiqueta | `bigdata-lalibertad-emr-r6`, `us-east-1`, `Proyecto=BigDataLaLibertad` |
| Runtime | EMR sobre EC2, Spark **3.5.8** observado, HDFS operativo, master `yarn`, deploy mode `client` |
| Perfil EC2 y rol asociado | `BigDataIraEventoEMR` |
| Bootstrap | [bootstrap_ira_evento.sh](scripts/ira-evento-v1/bootstrap_ira_evento.sh) en `s3://sistema-predictivo-bigdata-lalibertad/scripts/ira-evento-v1/bootstrap_ira_evento.sh` |
| Argumentos posicionales | `us-east-1`, endpoint DNS de RDS, usuario Linux efectivo del step/driver, `5432` |
| Python y archivo privado | `/opt/sistema-predictivo/ira-evento-v1/venv/bin/python` y `/etc/sistema-predictivo/ira-evento-v1.env` |
| Base, usuario y corte | `ira_evento_v1`, `ira_evento_worker`, `IRA_EVENT_FIRST_WEEK=2024-26`, `IRA_EVENT_MAX_WEEK_2024=26` |
| Campos por confirmar en AWS | Release label exacto, rol de servicio de EMR, tipos y cantidades de instancias, subred, grupos de seguridad, configuración de seguridad, destino de logs y valores efectivos de los argumentos del bootstrap. |

El step en el primario necesita leer el archivo privado, ejecutar el venv y escribir en su directorio HDFS. Obtener y guardar una copia saneada de la configuración exitosa antes de la presentación. Usar el ID de la sesión que se inspecciona.

```bash
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
aws emr list-clusters --cluster-states WAITING RUNNING
aws emr describe-cluster --cluster-id "$EMR_CLUSTER_ID"
aws emr list-bootstrap-actions --cluster-id "$EMR_CLUSTER_ID"
# Según InstanceCollectionType, ejecutar el comando correspondiente:
aws emr list-instance-groups --cluster-id "$EMR_CLUSTER_ID"
aws emr list-instance-fleets --cluster-id "$EMR_CLUSTER_ID"
```

#### Lambda V2 y evento S3

Configurar `bigdata-trigger-pipeline-ira` con handler `lambda_function.lambda_handler` en `us-east-1`. El ZIP V2 fija `scripts/ira-evento-v2/`. Configurar `S3_BUCKET=sistema-predictivo-bigdata-lalibertad`, `IRA_INPUT_PREFIX=entrada/ira/`, `EMR_CLUSTER_NAME=bigdata-lalibertad-emr-r6`, `EMR_PROJECT_TAG_VALUE=BigDataLaLibertad`, y `EMR_PYTHON` y `EMR_PIPELINE_CONFIG_FILE` con las rutas de la tabla. Lambda aporta la región.

Configurar la notificación directa `s3:ObjectCreated:*` con prefijo `entrada/ira/` y sufijo `.csv`. El bucket necesita permiso para invocar la función o alias efectivo. El rol Lambda necesita `elasticmapreduce:ListClusters`, `elasticmapreduce:DescribeCluster`, `elasticmapreduce:AddJobFlowSteps` y permisos de logs. Lambda requiere un único clúster activo con el nombre y la etiqueta esperados. El step usa `spark-submit --master yarn --deploy-mode client` y pasa `--ira-s3-key`, `--ira-s3-version-id`, `--silver --gold --model --serving`.

### Reactivar para una sesión

1. **RDS.** Si la instancia está detenida, iniciarla y esperar disponibilidad. Conectar por DNS y TLS. [Inicio de RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_StartInstance.html)

   ```bash
   aws rds start-db-instance --db-instance-identifier "$RDS_INSTANCE_ID"
   aws rds wait db-instance-available --db-instance-identifier "$RDS_INSTANCE_ID"
   ```

2. **Client VPN.** Conectar con el perfil autorizado si la asociación sigue activa. Si se retiró, reasociar la subred aprobada, esperar estado `associated`, revisar rutas y reglas de autorización y restaurar las rutas manuales necesarias. Comprobar DNS y acceso a RDS. [Asociar Client VPN](https://docs.aws.amazon.com/vpn/latest/clientvpn-admin/cvpn-working-target-associate.html) · [Rutas](https://docs.aws.amazon.com/vpn/latest/clientvpn-admin/cvpn-working-routes.html)

   ```bash
   aws ec2 associate-client-vpn-target-network \
     --client-vpn-endpoint-id "$VPN_ENDPOINT_ID" --subnet-id "$VPN_SUBNET_ID"
   aws ec2 describe-client-vpn-target-networks --client-vpn-endpoint-id "$VPN_ENDPOINT_ID"
   ```

3. **EMR.** Reutilizar el clúster si está `WAITING` o `RUNNING`. Si terminó, crearlo manualmente o clonar su configuración. Revisar los roles y el bootstrap antes de iniciar y tomar el ID nuevo para monitoreo. [Clonar un clúster EMR](https://docs.aws.amazon.com/emr/latest/ManagementGuide/clone-console.html)

### Comando principal de ingesta y verificación

Definir `IRA_CSV` con la ruta del CSV semanal autorizado y `IRA_KEY` con una clave nueva bajo `entrada/ira/`. Por ejemplo, `entrada/ira/IRA_2024_SE26.csv` en un entorno preparado hasta SE 25, con la SE 26 reservada. Ejecutar con RDS disponible, EMR activo y la notificación configurada:

```bash
aws s3api put-object --region us-east-1 \
  --bucket sistema-predictivo-bigdata-lalibertad \
  --key "$IRA_KEY" --body "$IRA_CSV" --content-type text/csv \
  --if-none-match '*' --query VersionId --output text
```

El comando devuelve el `VersionId` y evita reemplazar una clave existente. En la base usada en V2, SE 26 ya está publicada y es el máximo de ingesta configurado. Para una nueva publicación, usar un entorno preparado con una semana aún ausente o autorizar el siguiente corte compatible. Para repetir el evento original sin volver a cargar el CSV, seguir el [replay V2 con verificación SHA-256](infra/ira_evento_v2_aws.md#reenviar-la-versión-original).

Obtener el `StepId` en EMR o en los logs de Lambda. Usar el `published_run_id` de PostgreSQL como `RUN_ID` al verificar S3.

```bash
aws emr list-steps --cluster-id "$EMR_CLUSTER_ID"
aws emr describe-step --cluster-id "$EMR_CLUSTER_ID" --step-id "$STEP_ID" \
  --query 'Step.Status' --output json
BUCKET=sistema-predictivo-bigdata-lalibertad
aws s3 ls "s3://$BUCKET/ira-evento-v1/runs/$RUN_ID/" --recursive
aws s3 ls "s3://$BUCKET/ira-evento-v1/control/runs/$RUN_ID/" --recursive
aws s3 ls "s3://$BUCKET/ira-evento-v1/results/estadisticas/runs/$RUN_ID/" --recursive
PGSSLMODE=verify-full PGSSLROOTCERT="$PG_CA" \
  psql -X -h "$RDS_ENDPOINT" -p 5432 -d ira_evento_v1 -U "$PG_READER"
```

```sql
SELECT batch_id, file_name, status, published_run_id
FROM public.lotes ORDER BY ingest_timestamp DESC;

SELECT count(*) AS distritos_observados, sum(ira_total_menores_5) AS casos_ira
FROM public.fact_vigilancia_clima
WHERE ano = 2024 AND semana_epidemiologica = 26;

SELECT ano, semana_epidemiologica, count(*) AS predicciones
FROM public.predicciones_vigilancia
GROUP BY ano, semana_epidemiologica ORDER BY ano, semana_epidemiologica;

SELECT (SELECT count(*) FROM public.fact_vigilancia_clima) AS filas_gold,
       (SELECT count(*) FROM public.dim_ubigeo) AS distritos_historicos,
       (SELECT count(*) FROM public.dim_tiempo) AS registros_temporales;

SELECT m.run_id, m.rmse, m.mae, m.r2, m.baseline_rmse, m.baseline_mae, m.baseline_r2
FROM public.metricas_evaluacion m JOIN public.lotes l ON l.published_run_id = m.run_id
WHERE l.status = 'PUBLISHED' ORDER BY m.timestamp_evaluacion DESC;
```

En el log, comprobar `master=yarn`, `deployMode=client`, un `applicationId=application_…` y las verificaciones de las escrituras. `COMPLETED` también puede corresponder a un replay omitido por idempotencia. Revisar si cambió el `published_run_id`.

### Idempotencia y recuperación

- Bronze identifica el archivo por SHA-256. Pueden registrarse varios steps para el mismo evento. El bloqueo del driver serializa el proceso y omite el hash que ya está en `PUBLISHED`.
- `REGISTERED` indica que Bronze se registró. `PROCESSED_SILVER` y `PROCESSED_GOLD` son estados intermedios. Serving confirma `PUBLISHED` y `published_run_id` en la misma transacción que las filas publicadas.
- Para un lote incompleto, revisar el fallo del step y reenviar el evento con el `VersionId` original. Lambda genera un `run_id` nuevo. El driver verifica Bronze y reutiliza el lote existente. [Recuperación V2](infra/ira_evento_v2_aws.md)
- Un archivo de contenido distinto para una semana publicada se trata como un lote distinto. El código exige continuidad con la última semana publicada. Los UBIGEO ausentes quedan sin observación semanal y fuera de esa emisión de pronóstico. El modelo también excluye candidatos con rezagos incompletos.

### Demostración ante el docente

1. Abrir la revisión compartida con los permisos del docente y mostrar arquitectura, contrato, lote y cuarentena. Verificar RDS, Client VPN, EMR y Lambda antes de exponer.
2. Para una publicación nueva, usar un entorno preparado y ejecutar el comando principal. Mientras la ruta directa siga pendiente en V2, se puede mostrar el mecanismo probado mediante replay. En la base ya publicada, repetir el mismo objeto demuestra idempotencia. Para mostrar una primera publicación completa, se requiere un entorno con esa semana reservada.
3. Mostrar el step en EMR, los artefactos en S3, las consultas en PostgreSQL y la actualización manual del PBIX. Comparar con la tabla de resultados y guardar evidencia saneada del step y el `run_id`.

### Apagado de servicios

1. Detener nuevas cargas, esperar a que finalicen los steps y guardar la evidencia. Terminar el clúster de la sesión si es dedicado y ya no se necesita.

   ```bash
   aws emr terminate-clusters --cluster-ids "$EMR_CLUSTER_ID"
   aws emr wait cluster-terminated --cluster-id "$EMR_CLUSTER_ID"
   ```

2. Desconectar el cliente VPN. Solo para una asociación dedicada cuya retirada esté autorizada, registrar primero subred, reglas y rutas. La desasociación interrumpe el acceso y elimina las rutas asociadas. [Desasociar una red de Client VPN](https://docs.aws.amazon.com/vpn/latest/clientvpn-admin/cvpn-working-target-disassociate.html)

   ```bash
   aws ec2 disassociate-client-vpn-target-network \
     --client-vpn-endpoint-id "$VPN_ENDPOINT_ID" --association-id "$VPN_ASSOCIATION_ID"
   ```

3. Si la instancia RDS admite detención y ningún otro usuario la necesita, detenerla temporalmente. RDS vuelve a arrancar automáticamente tras siete días. El almacenamiento y los respaldos siguen generando cargos. [Detención temporal de RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_StopInstance.html)

   ```bash
   aws rds stop-db-instance --db-instance-identifier "$RDS_INSTANCE_ID"
   aws rds wait db-instance-stopped --db-instance-identifier "$RDS_INSTANCE_ID"
   ```

---

## 8. Estado del Proyecto

- [x] Selección de datasets, periodo común (2015-2024) y clave de integración (Ubigeo + Año + Semana Epidemiológica)
- [x] Esqueleto común, logging, sesión Spark y configuración por entorno (`src/common/`)
- [x] Ingesta incremental Bronze con verificación de hash SHA-256 (en local y tabla `lotes` de Amazon RDS) (`src/ingestion/`)
- [x] Limpieza Silver incremental particionada por año en Parquet (`src/preprocessing/`)
- [x] Integración Gold, feature engineering con lags 1-3 semanas y modelo dimensional (`src/integration/`)
- [x] Modelado predictivo con Spark MLlib y evaluación frente al baseline de persistencia (`src/modeling/`)
- [x] Esquema DDL y Serving hacia Amazon RDS PostgreSQL (`src/serving/`)
- [x] Orquestador maestro de inicio a fin con soporte Amazon EMR (`src/orchestration/run_pipeline.py`)
- [x] Guía de conexión para dashboards en Power BI conectados a Amazon RDS (`powerbi/README.md`)
- [x] Suite completa de pruebas unitarias automatizadas (`tests/`)

### Estado de IRA V2 y pendientes para la presentación

- [x] Reproducción del evento original en Lambda V2, step EMR completado y lote publicado en PostgreSQL.
- [ ] Comprobar con una cuenta con los permisos del docente que la revisión aprobada de `demo/ira-en-vivo` esté accesible desde el [repositorio oficial](https://github.com/Wilmer2003/Sistema_Predictivo_Big_Data).

- Validar el primer `put-object` directo de V2 con una semana nueva y conservar evidencia desde S3 hasta PostgreSQL. El aprovisionamiento del clúster y la reactivación de servicios se hacen manualmente.
- Verificar dos semanas consecutivas, los filtros y las medidas DAX con la copia de presentación. El código limita la ingesta a 2024 y admite configurar como máximo SE 26 o SE 27. Semanas o años posteriores requieren extender el contrato y las referencias.
- Conciliar los cuatro UBIGEO de cuarentena si se exige reproducir el corte completo del informe. Presentar el lote parcial con su cobertura real.

---

## 9. Equipo

Proyecto del Programa de Estudio de Ingeniería de Computación y Sistemas (UPAO). Docente: Ing. Armando Javier Caballero Alvarado.

| Integrante | Frente |
|---|---|
| Silva López, Wilmer | Coordinación, AWS (Etapa 0) y orquestación |
| Caipo Trujillo, Sonia | Ingeniería de datos: Bronze y Silver |
| Principe Huamanchumo, Luis | Análisis y modelado: Gold y MLlib |
| Sandoval Vargas, Robert | Calidad, documentación, PostgreSQL y Power BI |

---
*Sistema Predictivo Big Data: Vigilancia Epidemiológica en La Libertad (Perú)*

### Auditoría y métricas en AWS

Las instrucciones para instalar la corrección sin volver a correr el pipeline,
recuperar artefactos y cambiar las fuentes de Power BI están en la
[guía de auditoría y métricas en AWS](docs/arquitectura/aws_auditoria_metricas.md).

---

## 10. Evidencias de ejecución en AWS

Estas capturas documentan la ejecución exitosa de IRA V2 del 3 de diciembre de 2026. Se procesó el lote histórico parcial de 2024 SE 26 mediante un **replay del evento S3 original invocando Lambda**. El step terminó en `COMPLETED` y el lote quedó en `PUBLISHED`. Los valores de SE 27 son pronósticos del modelo para el lote histórico.

La próxima demostración mediante **carga directa de un CSV nuevo en S3** es una validación separada y sigue pendiente. Si esa demostración utiliza datos sintéticos, sus resultados se identificarán como sintéticos y se presentarán por separado.

### 01. Clúster EMR disponible

La consulta de estado muestra el clúster en `WAITING`, listo para recibir el step.

![Clúster EMR disponible](docs/evidencias/01_emr_activo.png)

### 02. Desencadenador S3 configurado

La consola confirma la asociación del bucket con Lambda. Esta captura acredita la configuración del desencadenador.

![Desencadenador S3 configurado](docs/evidencias/02_lambda_s3.png)

### 03. Artefactos V2 publicados

La terminal muestra los archivos bajo `scripts/ira-evento-v2/` y la actualización exitosa de Lambda.

![Artefactos V2 publicados](docs/evidencias/03_despliegue_v2.png)

### 04. Validación del CSV y replay

Se verifica el SHA-256 del archivo histórico parcial `IRA_2024_SE26.csv` y se invoca Lambda reproduciendo el evento de la versión original en S3. Lambda devuelve el step y el identificador de corrida.

![Validación del CSV y replay](docs/evidencias/04_validacion_dataset.png)

### 05. Step en ejecución

El step de esa corrida aparece en estado `RUNNING` en Amazon EMR.

![Step en ejecución](docs/evidencias/05_pipeline_running.png)

### 06. Step finalizado

El mismo step termina en `COMPLETED`. Entre el inicio y el fin del step transcurrieron aproximadamente 96 segundos.

![Step finalizado](docs/evidencias/06_pipeline_completed.png)

### 07. Lote publicado en PostgreSQL

La consulta a `public.lotes` muestra `IRA_2024_SE26.csv` en estado `PUBLISHED` con su identificador de publicación.

![Lote publicado en PostgreSQL](docs/evidencias/07_lote_published.png)

### 08. Conteos de Serving

PostgreSQL muestra 36.861 registros Gold, 69 predicciones, 84 distritos históricos, 497 registros temporales, un lote procesado y una evaluación.

![Conteos de Serving](docs/evidencias/08_resultados_gold.png)

### 09. Evaluación del modelo y persistencia

La consulta muestra RMSE, MAE y R² de 12,5593, 7,2138 y 0,6168 para Random Forest y de 14,1697, 7,8341 y 0,5123 para persistencia.

![Evaluación del modelo y persistencia](docs/evidencias/09_metricas_random_forest.png)

### 10. Predicciones para 2024 SE 27

La consulta muestra una muestra de diez pronósticos por UBIGEO. Los campos de casos reales y residuos están vacíos para esa emisión.

![Predicciones para 2024 SE 27](docs/evidencias/10_predicciones_se27.png)

### 11. Inventario en Amazon S3

El listado muestra los prefijos de Bronze, referencias, control, resultados y corridas en el entorno de IRA.

![Inventario en Amazon S3](docs/evidencias/11_prefijos_s3.png)

### 12. Visualización en Power BI

El informe muestra 69 distritos pronosticados para la SE 27, un lote publicado y la comparación de RMSE de Random Forest y persistencia.

![Visualización en Power BI](docs/evidencias/12_dashboard_powerbi_se27.png)
