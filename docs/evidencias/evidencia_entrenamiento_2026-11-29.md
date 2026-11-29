# Evidencias de limpieza, integración y entrenamiento (29/11/2026)

Predicción semanal de casos de IRA en menores de 5 años (`ira_total_menores_5`) en La Libertad.

## 1. Cómo se ejecutó

- Entorno local en Windows, Spark `local[2]`, 2 GB de memoria y prioridad baja. Duración total: 46.9 s.
- Silver, Gold y modelo se calcularon **en memoria** con las funciones del proyecto, mediante `script_entrenamiento_ligero.py`. No se usó `run_pipeline.py` ni `winutils.exe`.
- El código del proyecto no se modificó.
- Salida completa: `log_entrenamiento_2026-11-29.txt`.

Para repetirlo desde la raíz del proyecto:

```powershell
.venv\Scripts\python.exe docs\evidencias\script_entrenamiento_ligero.py . $env:TEMP
```

## 2. Datos

| Etapa | Filas |
|---|---|
| IRA Bronze | 38085 |
| IRA Silver | 36865 |
| SENAMHI Bronze | 36530 |
| SENAMHI Silver | 36530 |
| Gold (IRA + clima) | 36865 |
| Gold sin dato de clima | 0 |
| Claves duplicadas en Gold | 0 |
| Entrenamiento (2015 a 2022) | 30633 |
| Prueba (2023 a semana 26 de 2024) | 5980 |

## 3. Resultados

Modelo: Random Forest, 50 árboles, profundidad máxima 8. La referencia (persistencia) predice que esta semana habrá los mismos casos que la anterior. En RMSE y MAE un valor menor es mejor; en R², uno mayor.

| Modelo | RMSE | MAE | R² |
|---|---|---|---|
| Referencia de persistencia | 13.5388 | 7.2547 | 0.5318 |
| **Random Forest sin fuga (12 variables), resultado válido** | 11.9084 | 6.8115 | 0.6378 |
| Random Forest con el código actual (14 variables), no válido | 4.8668 | 2.6395 | 0.9395 |

El modelo válido reduce el RMSE en 12.04 % y el MAE en 6.11 % frente a la referencia.

### Por qué la corrida de 14 variables no es válida

`ira_total_menores_5_media_movil_3s` y `delta_ira_total_menores_5_1s` se calculan con los casos de la misma semana que se quiere predecir, así que el modelo recibe parte de la respuesta. La primera concentra el 42.1 % de la importancia. Existe una corrección en la rama `test/gold-sin-fuga` (commit `33090e9`) que no está en la rama actual.

## 4. Importancia de variables (modelo válido)

| Variable | Importancia |
|---|---|
| `ira_total_menores_5_lag1` | 32.3 % |
| `ira_total_menores_5_lag3` | 26.2 % |
| `ira_total_menores_5_lag2` | 24.9 % |
| `temp_media_promedio_lag1` | 2.3 % |
| `dias_con_lluvia_lag1` | 2.0 % |
| `temp_media_promedio_lag2` | 2.0 % |
| `delta_temp_media_promedio_1s` | 2.0 % |
| `precipitacion_total_lag3` | 1.8 % |
| `temp_media_promedio_lag3` | 1.8 % |
| `temp_media_promedio_media_movil_3s` | 1.6 % |
| `precipitacion_total_lag2` | 1.6 % |
| `precipitacion_total_lag1` | 1.5 % |

## 5. Limitaciones

1. **Se pierden casos en Silver.** El archivo de IRA tiene 1084 combinaciones de ubigeo, año y semana repetidas; en las filas revisadas se diferencian por `Codigo_Departamento` (13 y 50), y 1078 tienen conteos distintos. `limpiar_ira.py` conserva una sola fila: se eliminan 1220 y, quitando repetidas en el orden del archivo, el total de IRA en menores de 5 años baja de 931 739 a 861 185 (7,6 %). Spark no garantiza cuál fila conserva, por lo que la cifra exacta y las métricas pueden variar. Hay que decidir si esas filas se suman antes de dar los resultados por definitivos.
2. Dos variables de temperatura (`temp_media_promedio_media_movil_3s` y `delta_temp_media_promedio_1s`) usan el clima de la misma semana. Para pronosticar con anticipación habría que revisarlas.
3. El modelo no quedó guardado en disco: Spark no pudo serializarlo en esta computadora. Sí quedaron las métricas, las predicciones de prueba y los árboles.
4. No se escribieron las capas Silver ni Gold en Parquet, no se ejecutó la carga a PostgreSQL (Serving) y no se entrenó un modelo de malaria.

## 6. Archivos generados

En `results/estadisticas/` (carpeta que Git ignora): `metricas_evaluacion.json`, `metricas_sin_fuga.json`, `metricas_codigo_actual_con_fuga.json`, `predicciones_prueba_sin_fuga.csv` y `arboles_rf_ira_sin_fuga.txt`.
