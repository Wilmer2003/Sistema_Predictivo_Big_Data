# Datos

Esta carpeta **no se versiona**: Git ignora todo su contenido, salvo este archivo y los `.gitkeep` que conservan la estructura.

| Carpeta local | Capa | Prefijo en Amazon S3 |
|---|---|---|
| `raw/` | Bronze | `bronze/` |
| `processed/` | Silver | `silver/` |
| `curated/` | Gold | `gold/` |

Cada capa tiene una subcarpeta por fuente (`ira/`, `malaria/`, `senamhi/`; en Gold, `epidemiologia_clima/`). En modo Cloud, los modelos MLlib se almacenan en `modelos/`.

Los archivos se comparten por el Drive del grupo y por el bucket de Amazon S3 (`s3://<bucket>/`). Para trabajar en local, coloca cada archivo en la carpeta de su capa y fuente.

El extracto de detalle de malaria recibido para las pruebas y su procedimiento de ingesta están documentados en [Dataset de malaria y conexión con Power BI](../docs/dataset_malaria_y_powerbi.md). Los CSV permanecen locales y no se versionan.
