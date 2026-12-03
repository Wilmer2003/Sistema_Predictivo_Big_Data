# Demostración local de IRA

Los dos CSV de `demo/fixtures/` contienen conteos sintéticos y etiquetas
`DEMO_SINTETICA`. Comparten 192 claves, con tres distritos y semanas 1–16
de 2021 a 2024. El segundo archivo cambia las medidas de todas las claves
para demostrar la actualización en Serving. El diccionario oficial del
MINSA publica totales para menores de cinco años y el pipeline requiere
grupos de edad más detallados para IRA y neumonía. Las semanas de 2025
también quedan fuera del contrato actual. La demo usa conteos fabricados
y clima local SENAMHI existente.

## Ejecutar el lunes

Desde el repositorio, con Java, Python 3.12 con las dependencias del
proyecto y las herramientas de PostgreSQL instaladas. Si el entorno
virtual o PostgreSQL están en otra ruta, pasar `-Python` y
`-PostgresBin`. Si el CSV local de SENAMHI está en otra carpeta, usar
`-Clima <ruta-al-CSV>`.

```powershell
$Demo = Join-Path ([IO.Path]::GetTempPath()) ('IRA-DEMO-LUNES-' + [guid]::NewGuid().ToString('N'))
.\infra\demo_ira.ps1 -Escenario Ensayo -Workspace $Demo
.\infra\demo_ira.ps1 -Escenario Presentacion -Workspace $Demo
# Repetir la segunda orden comprueba la idempotencia por hash.
.\infra\demo_ira.ps1 -Escenario Presentacion -Workspace $Demo
# Al terminar la demostración:
.\infra\demo_ira.ps1 -Workspace $Demo -Detener
```

Para seleccionar un CSV explícitamente, pasar `-Csv` en lugar de
`-Escenario`. La presentación se puede ejecutar desde una base vacía.
Para demostrar una **actualización de claves existentes**, ejecutar
primero el ensayo en ese mismo Workspace. Usar un Workspace nuevo para
cada demostración independiente. Una huella ya publicada se omite, incluso
si un lote posterior cambió los valores visibles.

Cada ejecución registra Bronze y Silver, construye Gold, entrena un
Random Forest de demostración con corte 2022/2023, genera predicciones
para la partición de prueba que tiene características completas y guarda
el reporte. Publica hechos, predicciones, lote y métricas en una
transacción local. Los valores por clave se actualizan cuando difieren.
El script valida las sumas publicadas frente al CSV y al resultado de
predicción de Spark. El esquema y el servicio de producción conservan
su comportamiento actual. Los artefactos se escriben bajo el Workspace
temporal y no sustituyen resultados, predicciones, lotes ni referencia
histórica del repositorio. La demo combina IRA y SENAMHI, dejando la
compatibilidad histórica de malaria nula en su copia aislada.

## Validar en Power BI Desktop

1. Abrir **una copia** del PBIX y rotular la página `Demo IRA — datos sintéticos`.
2. En Power Query fijar `PostgresServidor` al valor `127.0.0.1:puerto`
   que imprime el script y `PostgresBaseDatos` a `ira_demo`. Usar el
   usuario `ira_demo` y la clave del archivo local indicado por el script.
   Mantener el servidor PostgreSQL de demo activo durante la actualización.
3. En la copia que ya conecta lotes y métricas a PostgreSQL, conservar esos
   orígenes. Si aún usa JSON, aplicar los pasos de **Sustituir las fuentes
   JSON por PostgreSQL** en [la guía de Power BI](../powerbi/README.md).
   Así se ven ambos lotes y la evaluación más reciente.
4. Si la copia contiene la consulta separada de vigilancia de malaria,
   mantenerla sin actualizar durante la demo y no reutilizar su origen
   para IRA. La base aislada contiene únicamente tablas para esta demo.
   En una copia preexistente de la rama original se puede usar directamente
   el informe tradicional de IRA, auditoría y predicciones.
5. Actualizar y comparar el total IRA, predicciones, lotes y métricas con
   la salida SQL del script y `ultimo_resumen.json`. Refrescar después
   de cada ejecución. La segunda carga muestra el nuevo total en las mismas
   claves y conserva el primer lote y su reporte.

El entrenamiento es una demostración del flujo. Sus métricas corresponden
a IRA sintética y no estiman desempeño epidemiológico en producción.

| Control observado con SENAMHI local | Ensayo | Presentación | Reintento de presentación |
|---|---:|---:|---:|
| Claves IRA publicadas | 192 | 192 | 192 |
| Total IRA sintético | 4.458 | 5.322 | 5.322 |
| Predicciones publicadas | 96 | 96 | 96 |
| Lotes acumulados | 1 | 2 | 2 |
| Evaluaciones acumuladas | 1 | 2 | 2 |
| RMSE de la evaluación visible | 3,3517 | 3,6273 | 3,6273 |

El segundo archivo actualizó 192 hechos y 96 predicciones. Para ambos
archivos hubo cobertura SENAMHI en las 64 claves año-semana y se
obtuvieron 87 filas de entrenamiento y 96 de prueba con las 14
características del modelo. Las semanas del fixture son un recorte anual.
Los rezagos del código base avanzan por observaciones dentro del distrito,
incluido el salto entre el final de un recorte y el inicio del siguiente.
