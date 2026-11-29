# Evidencias de ingesta y pipeline (28/11/2026)

Rama: `feat/ingesta-malaria`, commit `3ffe870`. Entorno local en Windows (`PIPELINE_ENV=local`).

## 1. Lotes registrados en Bronze

Tomado de `data/control/batch_control.json`. Las horas están en UTC (Perú es UTC-5), por eso figuran como 29/11. La última columna compara el SHA-256 de la copia en Bronze con el registrado.

| Fuente | Lote | Archivo | Bytes | Hora de ingesta (UTC) | SHA-256 | Copia coincide |
|---|---|---|---|---|---|---|
| ira | `ira_20261128_368eeab3` | IRA_La_Libertad_2015_2024 (1).csv | 2422666 | 2026-11-29T00:09:34 | `368eeab337319abb0f18b2c4aff8437bc417dbc01d9634783249387f32358bc2` | Sí |
| senamhi | `senamhi_20261128_e7d67619` | Clima_LaLibertad_2015_2024_Completo (1).csv | 1984140 | 2026-11-29T00:09:35 | `e7d6761956b3a8e1d69aa9543ea337c8023e809ac35e01aa0cb75e3dd948037a` | Sí |
| malaria | `malaria_20261128_1996211c` | malaria_limpio (1).csv | 58001765 | 2026-11-29T02:50:39 | `1996211cc340a20116f5566115723bf5cc361146a93f1e9de7ebc321247ce636` | Sí |

Ruta de cada copia: `data/raw/<fuente>/fecha_ingesta=2026-11-28/`.

## 2. Ejecución del orquestador, fase Bronze

Corrida de verificación del 29/11 a las 00:08 (hora de Perú), sobre una carpeta temporal para no tocar los datos del proyecto. Se ejecutó dos veces: la primera carga las tres fuentes y la segunda las omite por duplicadas. Las dos últimas líneas muestran que el control de lotes real no cambió.

```text
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: ==================================================
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]:   INICIANDO EJECUCIÓN DEL PIPELINE PREDICTIVO
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]:   Entorno: local | Modo AWS: False
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: ==================================================
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: 
--- [FASE 1: BRONZE - INGESTA DE LOTES] ---
2026-11-29 00:08:04 [INFO] [Ingesta_IRA]: Iniciando ingesta de IRA desde: C:\Users\User\OneDrive\hoja\Desktop\Proyectos\Sistema_Predictivo_Big_Data\data\raw\ira\IRA_La_Libertad_2015_2024 (1).csv (force=False)
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Verificando hash SHA-256 para [ira]: 368eeab337319abb0f18b2c4aff8437bc417dbc01d9634783249387f32358bc2 (2422666 bytes)
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Copiando archivo a la capa Bronze: C:\Users\User\AppData\Local\Temp\claude\7d5c32a473ed6a71\cba037e3-2706-42e9-8327-5f19213bcb23\scratchpad\verif\raw\ira\fecha_ingesta=2026-11-29\IRA_La_Libertad_2015_2024 (1).csv
2026-11-29 00:08:04 [INFO] [src.ingestion.batch_manager]: Lote registrado en control local: [ira_20261129_368eeab3] Fuente: ira | Hash: 368eeab33731
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Ingesta completada exitosamente para lote: ira_20261129_368eeab3
2026-11-29 00:08:04 [INFO] [Ingesta_IRA]: Ingesta de IRA finalizada exitosamente. Lote: ira_20261129_368eeab3
2026-11-29 00:08:04 [INFO] [Ingesta_Malaria]: Iniciando ingesta de Malaria desde: C:\Users\User\OneDrive\hoja\Desktop\Proyectos\Sistema_Predictivo_Big_Data\data\raw\malaria\malaria_limpio (1).csv (force=False)
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Verificando hash SHA-256 para [malaria]: 1996211cc340a20116f5566115723bf5cc361146a93f1e9de7ebc321247ce636 (58001765 bytes)
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Copiando archivo a la capa Bronze: C:\Users\User\AppData\Local\Temp\claude\7d5c32a473ed6a71\cba037e3-2706-42e9-8327-5f19213bcb23\scratchpad\verif\raw\malaria\fecha_ingesta=2026-11-29\malaria_limpio (1).csv
2026-11-29 00:08:04 [INFO] [src.ingestion.batch_manager]: Lote registrado en control local: [malaria_20261129_1996211c] Fuente: malaria | Hash: 1996211cc340
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Ingesta completada exitosamente para lote: malaria_20261129_1996211c
2026-11-29 00:08:04 [INFO] [Ingesta_Malaria]: Ingesta de Malaria finalizada exitosamente. Lote: malaria_20261129_1996211c
2026-11-29 00:08:04 [INFO] [Ingesta_SENAMHI]: Iniciando ingesta de SENAMHI desde: C:\Users\User\OneDrive\hoja\Desktop\Proyectos\Sistema_Predictivo_Big_Data\data\raw\senamhi\Clima_LaLibertad_2015_2024_Completo (1).csv (force=False)
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Verificando hash SHA-256 para [senamhi]: e7d6761956b3a8e1d69aa9543ea337c8023e809ac35e01aa0cb75e3dd948037a (1984140 bytes)
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Copiando archivo a la capa Bronze: C:\Users\User\AppData\Local\Temp\claude\7d5c32a473ed6a71\cba037e3-2706-42e9-8327-5f19213bcb23\scratchpad\verif\raw\senamhi\fecha_ingesta=2026-11-29\Clima_LaLibertad_2015_2024_Completo (1).csv
2026-11-29 00:08:04 [INFO] [src.ingestion.batch_manager]: Lote registrado en control local: [senamhi_20261129_e7d67619] Fuente: senamhi | Hash: e7d6761956b3
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Ingesta completada exitosamente para lote: senamhi_20261129_e7d67619
2026-11-29 00:08:04 [INFO] [Ingesta_SENAMHI]: Ingesta de SENAMHI finalizada exitosamente. Lote: senamhi_20261129_e7d67619
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: 
==================================================
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]:   FASE DE INGESTA BRONZE COMPLETADA EXITOSAMENTE
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: ==================================================
CORRIDA 1 True
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: ==================================================
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]:   INICIANDO EJECUCIÓN DEL PIPELINE PREDICTIVO
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]:   Entorno: local | Modo AWS: False
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: ==================================================
2026-11-29 00:08:04 [INFO] [Orquestador_Pipeline]: 
--- [FASE 1: BRONZE - INGESTA DE LOTES] ---
2026-11-29 00:08:04 [INFO] [Ingesta_IRA]: Iniciando ingesta de IRA desde: C:\Users\User\OneDrive\hoja\Desktop\Proyectos\Sistema_Predictivo_Big_Data\data\raw\ira\IRA_La_Libertad_2015_2024 (1).csv (force=False)
2026-11-29 00:08:04 [INFO] [src.ingestion.raw_ingestor]: Verificando hash SHA-256 para [ira]: 368eeab337319abb0f18b2c4aff8437bc417dbc01d9634783249387f32358bc2 (2422666 bytes)
2026-11-29 00:08:04 [WARNING] [src.ingestion.raw_ingestor]: El archivo ya fue ingerido y procesado previamente con hash SHA-256: 368eeab33731. Omitiendo carga.
2026-11-29 00:08:04 [INFO] [Ingesta_IRA]: Lote de IRA ya existente (duplicado). Proceso omitido sin error.
2026-11-29 00:08:04 [INFO] [Ingesta_Malaria]: Iniciando ingesta de Malaria desde: C:\Users\User\OneDrive\hoja\Desktop\Proyectos\Sistema_Predictivo_Big_Data\data\raw\malaria\malaria_limpio (1).csv (force=False)
2026-11-29 00:08:05 [INFO] [src.ingestion.raw_ingestor]: Verificando hash SHA-256 para [malaria]: 1996211cc340a20116f5566115723bf5cc361146a93f1e9de7ebc321247ce636 (58001765 bytes)
2026-11-29 00:08:05 [WARNING] [src.ingestion.raw_ingestor]: El archivo ya fue ingerido y procesado previamente con hash SHA-256: 1996211cc340. Omitiendo carga.
2026-11-29 00:08:05 [INFO] [Ingesta_Malaria]: Lote de Malaria ya existente (duplicado). Proceso omitido sin error.
2026-11-29 00:08:05 [INFO] [Ingesta_SENAMHI]: Iniciando ingesta de SENAMHI desde: C:\Users\User\OneDrive\hoja\Desktop\Proyectos\Sistema_Predictivo_Big_Data\data\raw\senamhi\Clima_LaLibertad_2015_2024_Completo (1).csv (force=False)
2026-11-29 00:08:05 [INFO] [src.ingestion.raw_ingestor]: Verificando hash SHA-256 para [senamhi]: e7d6761956b3a8e1d69aa9543ea337c8023e809ac35e01aa0cb75e3dd948037a (1984140 bytes)
2026-11-29 00:08:05 [WARNING] [src.ingestion.raw_ingestor]: El archivo ya fue ingerido y procesado previamente con hash SHA-256: e7d6761956b3. Omitiendo carga.
2026-11-29 00:08:05 [INFO] [Ingesta_SENAMHI]: Lote de SENAMHI ya existente (duplicado). Proceso omitido sin error.
2026-11-29 00:08:05 [INFO] [Orquestador_Pipeline]: 
==================================================
2026-11-29 00:08:05 [INFO] [Orquestador_Pipeline]:   FASE DE INGESTA BRONZE COMPLETADA EXITOSAMENTE
2026-11-29 00:08:05 [INFO] [Orquestador_Pipeline]: ==================================================
CORRIDA 2 True
ira_20261129_368eeab3 IRA_La_Libertad_2015_2024 (1).csv REGISTERED
malaria_20261129_1996211c malaria_limpio (1).csv REGISTERED
senamhi_20261129_e7d67619 Clima_LaLibertad_2015_2024_Completo (1).csv REGISTERED
612bd1e02bd111eb228b15cf9bdec64c54b0c72b8378975b8c2f739aa82c9f4f *data/control/batch_control.json
612bd1e02bd111eb228b15cf9bdec64c54b0c72b8378975b8c2f739aa82c9f4f *data/control/batch_control.json
```

## 3. Reglas Silver de malaria

Probadas en memoria con una sesión mínima de Spark, sin guardar Parquet. Sobre La Libertad quedan 490 filas:

```text
RESULTADO Row(especie_codigo='B51', count=477)
RESULTADO Row(especie_codigo='B50', count=13)
RESULTADO Row(min(ano)=2015, max(ano)=2022, count(DISTINCT ubigeo)=16)
```

## 4. Pruebas automáticas

Primera corrida completa: `43 passed, 1 skipped, 9 errors, 3 subtests passed in 91.43s`. Los 9 errores incluyen `FileNotFoundError` porque no existía la carpeta temporal indicada a pytest.

Repetición de `tests/test_aws_artifacts.py` y `tests/test_ingestion.py`, con la carpeta creada: `18 passed in 0.26s`. Esto cubre 8 de los 9 errores.

Queda sin verificar `test_reintento_ingesta_y_snapshot_silver`.

## 5. Alcance

| Fase | Estado en esta verificación |
|---|---|
| Bronze (ingesta de IRA, malaria y SENAMHI) | Ejecutada correctamente |
| Silver | No se pudo ejecutar completa: Spark no arranca porque faltan `winutils.exe`, `hadoop.dll` y `HADOOP_HOME`. Solo se probaron las reglas de malaria en memoria |
| Gold, Modelo y Serving | No ejecutadas |
