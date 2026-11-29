# Dataset de malaria y conexión con Power BI

## Dataset recibido

El archivo de prueba disponible localmente es `data/raw/malaria/malaria_limpio (1).csv`. El nombre conserva el sufijo `(1)` añadido al descargarlo desde Drive. El archivo tiene aproximadamente 58 MB y contiene 566,958 filas de detalle, con años entre 2009 y 2024. Incluye registros de malaria por *P. vivax* y *P. falciparum*.

Columnas observadas:

| Campo | Uso |
|---|---|
| `departamento`, `provincia`, `distrito` | Ubicación declarada en la fuente |
| `localidad`, `localcod` | Localidad y código local |
| `ubigeo` | Código geográfico usado para validar y filtrar La Libertad |
| `enfermedad` | Descripción de la especie; se mapea a B50 o B51 |
| `ano`, `semana` | Año y semana epidemiológica |
| `edad`, `tipo_edad`, `edad_anios`, `sexo` | Datos demográficos de la fuente |
| `diresa` | Código DIRESA declarado |

El archivo es de alcance nacional. La presencia de una fila en el CSV no implica que pase los controles de calidad ni que corresponda al periodo y departamento del análisis. Silver valida esquema, Ubigeo, departamento, año, semana, edad y concordancia de especie con diagnóstico cuando este se proporciona. El periodo configurado para el proyecto es 2015–2024 y el departamento de análisis es La Libertad. No interpretar el número de filas del archivo como casos confirmados sin validar la semántica con la fuente.

## Ingesta local

La ingesta copia el CSV a Bronze y registra su SHA-256 en `data/control/batch_control.json`. El archivo fuente queda en su ubicación; la copia Bronze se crea bajo `data/raw/malaria/fecha_ingesta=AAAA-MM-DD/`. Al repetir la ingesta del mismo contenido, el hash permite omitir el duplicado.

Comando para ingerir las tres fuentes detectadas en las carpetas de datos:

```powershell
python -m src.orchestration.run_pipeline --ingest
```

En la ejecución local del 28 de noviembre de 2026, el lote de malaria quedó registrado como `malaria_20261128_1996211c`, con SHA-256 `1996211cc340a20116f5566115723bf5cc361146a93f1e9de7ebc321247ce636`. IRA y SENAMHI se reconocieron como duplicados ya ingeridos. Los CSV y el registro local están ignorados por Git.

La ingesta Bronze no valida el contenido de las filas. La publicación Silver es una etapa separada y requiere Spark:

```powershell
python -m src.preprocessing.limpiar_malaria --archivo "data/raw/malaria/fecha_ingesta=2026-11-28/malaria_limpio (1).csv"
```

La carpeta concreta puede variar según la fecha de ingesta. Silver conserva un único extracto completo como `data/processed/malaria/parquet_detalle_v1`; si el CSV no pasa los controles, la etapa termina con un error de calidad y no se debe presentar como dataset validado.

## Informe Power BI compartido

El archivo compartido es `C:\imagenes\Sistema_Predictivo_Big_Data.pbix.zip`. El ZIP contiene un paquete PBIX válido. La inspección de su diseño confirma tres páginas (`Vigilancia epidemiológica`, `Estado del pipeline` y `Predicciones ML`), 55 visuales y una referencia a `Vigilancia_Malaria` en la página epidemiológica. Los metadatos indican que se creó desde Power BI Service (Cloud).

El paquete proporcionado permanece en `C:\imagenes`; no se copió al repositorio. La inspección del diseño confirma la referencia visual, pero no permite certificar la conexión activa, las credenciales ni que el conjunto de datos se actualice correctamente en el servicio. Eso requiere abrir el informe en Power BI y comprobar su configuración de conexión y actualización.

El repositorio ya contiene una guía para la conexión de la consulta de vigilancia de malaria en [vigilancia_malaria.md](../powerbi/vigilancia_malaria.md) y las instrucciones de parámetros y actualización en [Power BI](../powerbi/README.md). La consulta de malaria documentada usa `public.vw_vigilancia_malaria`, publicada por el flujo independiente de malaria. No conectar el CSV nacional directamente como si fuera la tabla Gold ni reemplazar la tabla de IRA/clima.

### Conexión al servicio en la nube

1. Abrir el PBIX en Power BI Desktop y configurar `PostgresServidor` y `PostgresBaseDatos` con el endpoint y base de PostgreSQL definidos por el equipo. Mantener la conexión mediante VPN/TLS cuando RDS no tenga acceso público.
2. Añadir la consulta `Vigilancia_Malaria` según la guía enlazada y validar la vista `public.vw_vigilancia_malaria` y las medidas antes de guardar.
3. Publicar el PBIX al espacio de trabajo autorizado de Power BI.
4. En Power BI Service, configurar credenciales y el método de conexión para PostgreSQL. Si el servicio no puede alcanzar el endpoint privado de RDS directamente, el administrador debe disponer de un gateway conectado a la red/VPN con acceso a RDS; no abrir RDS públicamente solo para habilitar la actualización.
5. Ejecutar una actualización manual y confirmar que termina correctamente antes de programar una frecuencia. Revisar las credenciales, los parámetros y los datos visibles en el informe.

El conector PostgreSQL de Power Query admite conexiones cloud y conexiones mediante gateway. La opción aplicable depende de cómo esté expuesto RDS y de la red disponible para el espacio de trabajo. Consultar la documentación oficial de [conexión PostgreSQL](https://learn.microsoft.com/en-us/power-query/connectors/postgresql) y [gateways de Power BI](https://learn.microsoft.com/en-us/power-bi/connect-data/service-gateway-onprem).

## Archivos de datos abiertos

Revisión de los CSV de datos abiertos descargados. No forman parte del repositorio y no se usaron en la ingesta descrita arriba.

| Archivo | Filas de datos | Observación |
|---|---|---|
| `datos_abiertos_vigilancia_malaria_2009_2024.csv` | 597 141 | Comillas mal formadas: cada línea viene envuelta como un solo campo. Requiere corrección antes de usarlo en Silver. |
| `datos_abiertos_vigilancia_iras_2000_2024.csv` | 1 048 575 | Sin encabezado. Tiene 1 048 576 líneas, el límite de filas de Excel, por lo que probablemente está truncado. |
| `datos_abiertos_vigilancia_dengue_2000_2024.csv` | 1 029 421 | Separado por `;`. El pipeline no tiene una fuente de dengue. |
