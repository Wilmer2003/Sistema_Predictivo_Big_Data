# Despliegue aislado de IRA semanal

La Lambda `bigdata-trigger-pipeline-ira` ejecuta `lambda_function.lambda_handler`. El destino es un único clúster `bigdata-lalibertad-emr-r6` en estado `WAITING` o `RUNNING`, con la etiqueta `Proyecto=BigDataLaLibertad`. Usa Spark 3.5 en YARN. La Lambda y el bucket deben estar en la misma región.

## Datos y base de la primera corrida

- Preparar dos copias Parquet de solo lectura para el perfil EMR: `s3://sistema-predictivo-bigdata-lalibertad/ira-evento-v1/referencia/ira/` con Silver IRA validado y `…/ira-evento-v1/referencia/senamhi/` con Silver SENAMHI diario y columna `Fecha`. El pipeline toma del primero las semanas anteriores a `IRA_EVENT_FIRST_WEEK`. Para reproducir SE 26, requiere que la referencia llegue al menos a SE 25 y que el CSV reservado tenga una fila aprobada por UBIGEO. Si el extracto original contiene conflictos, resolverlos contra la fuente antes de subirlo. Una referencia con claves repetidas se rechaza.
- Preparar la base separada `ira_evento_v1` en el RDS existente. Provisionar el rol dedicado `ira_evento_worker` sin permisos de escritura sobre la base operativa. El rol de migración ejecuta `schema.sql` y después los privilegios aislados. Las credenciales pueden provenir de una configuración privada de `psql`.

```bash
psql -X -v ON_ERROR_STOP=1 -d ira_evento_v1 -f src/serving/schema.sql
psql -X -v ON_ERROR_STOP=1 -d ira_evento_v1 -f infra/ira_evento_postgres.sql
```

- La primera semana queda fijada para esa base. El valor de consenso para la reproducción es `IRA_EVENT_FIRST_WEEK=2024-26` con `IRA_EVENT_MAX_WEEK_2024=26`. Para iniciar directamente en SE 27, usar una base aislada vacía con `IRA_EVENT_FIRST_WEEK=2024-27`, `IRA_EVENT_MAX_WEEK_2024=27`, referencia IRA aprobada hasta SE 26 y el CSV oficial compatible de SE 27. El pronóstico siguiente a SE 26 puede salir para SE 27 aunque el límite de **ingesta** siga fijado en SE 26.
- Comprobar que el versionado del bucket está en `Enabled` antes del primer envío. Configurar la notificación directa `s3:ObjectCreated:*` con prefijo `entrada/ira/` y sufijo `.csv`. Usar un nombre como `IRA_2024_SE26.csv`; la Lambda pasa el `VersionId` exacto.

```bash
aws s3api get-bucket-versioning --bucket sistema-predictivo-bigdata-lalibertad --query Status --output text
```

## Publicar el paquete

Desde la raíz del repositorio, los cuatro `put-object` fallan si el objeto ya existe. Usar un prefijo de versión nuevo para publicar una revisión posterior. El prefijo de auditoría previo queda fuera de estas operaciones.

```bash
set -e
BUCKET=sistema-predictivo-bigdata-lalibertad
PREFIX=scripts/ira-evento-v1
for NAME in run_pipeline.py src.zip requirements.txt install_emr_dependencies.sh; do
  aws s3api put-object --bucket "$BUCKET" --key "$PREFIX/$NAME" \
    --body "$PREFIX/$NAME" --if-none-match '*'
done
```

Los artefactos de empaquetado se regeneran copiando el lanzador, requisitos e instalador y ejecutando el empaquetador del repositorio sobre la misma revisión:

```bash
cp src/orchestration/run_pipeline.py requirements.txt infra/install_emr_dependencies.sh scripts/ira-evento-v1/
python3 infra/package_emr.py scripts/ira-evento-v1/src.zip
```

Para cargar el código preparado en la función existente, desde la raíz:

```bash
aws lambda update-function-code --function-name bigdata-trigger-pipeline-ira \
  --zip-file fileb://scripts/ira-evento-v1/lambda.zip
```

## Perfil y configuración de EMR

Usar [la política de datos](ira_evento_emr_policy.json) en el rol del perfil EC2 dedicado a este clúster. Conservar sus permisos operativos de EMR, logs y red. El rol de IRA tiene una denegación explícita de escrituras en las rutas productivas y las referencias. Evitar reutilizarlo en el publicador de malaria. Si el bucket usa SSE-KMS, la clave correspondiente debe permitir `kms:Decrypt` para lecturas y `kms:GenerateDataKey` más `kms:Decrypt` para las escrituras autorizadas.

```bash
aws iam put-role-policy --role-name "$IRA_EMR_EC2_ROLE" \
  --policy-name IraEventoV1DataAccess \
  --policy-document file://infra/ira_evento_emr_policy.json
```

En cada nodo EMR, copiar los requisitos y el instalador del prefijo nuevo e instalar el entorno en la ruta absoluta fijada para el despliegue:

```bash
set -e
BOOTSTRAP_DIR=$(mktemp -d)
S3_ARTIFACTS=s3://sistema-predictivo-bigdata-lalibertad/scripts/ira-evento-v1
aws s3 cp "$S3_ARTIFACTS/requirements.txt" "$BOOTSTRAP_DIR/requirements.txt"
aws s3 cp "$S3_ARTIFACTS/install_emr_dependencies.sh" "$BOOTSTRAP_DIR/install_emr_dependencies.sh"
EMR_PYTHON="$(command -v python3)" bash "$BOOTSTRAP_DIR/install_emr_dependencies.sh" \
  "$BOOTSTRAP_DIR/requirements.txt" /opt/sistema-predictivo/ira-evento-v1/venv
test -x /opt/sistema-predictivo/ira-evento-v1/venv/bin/python
test -r /etc/sistema-predictivo/ira-evento-v1.env
```

La última comprobación se hace con la identidad efectiva que ejecutará el driver de YARN. Provisionar previamente `/etc/sistema-predictivo/ira-evento-v1.env` en cada nodo elegible, con lectura restringida y la CA de RDS en una ruta local. El archivo define `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB=ira_evento_v1`, `POSTGRES_SCHEMA=public`, `POSTGRES_USER=ira_evento_worker`, `POSTGRES_PASSWORD`, `POSTGRES_SSLMODE=verify-full`, `POSTGRES_SSLROOTCERT` y los dos cortes descritos arriba. La ruta del Python es la que crea el instalador; las rutas requieren confirmación en el nuevo clúster. El driver solo incorpora el clima histórico de referencia y deja nulas las columnas de compatibilidad de malaria en su Gold aislado.

| Variable de Lambda | Valor |
|---|---|
| `S3_BUCKET` | `sistema-predictivo-bigdata-lalibertad` |
| `IRA_INPUT_PREFIX` | `entrada/ira/` |
| `EMR_CLUSTER_NAME` | `bigdata-lalibertad-emr-r6` |
| `EMR_PROJECT_TAG_VALUE` | `BigDataLaLibertad` |
| `EMR_SCRIPTS_PREFIX` | `scripts/ira-evento-v1` |
| `EMR_PYTHON` | `/opt/sistema-predictivo/ira-evento-v1/venv/bin/python` |
| `EMR_PIPELINE_CONFIG_FILE` | `/etc/sistema-predictivo/ira-evento-v1.env` |

Lambda aporta `AWS_REGION`. El rol de Lambda requiere `elasticmapreduce:ListClusters`, `DescribeCluster` y `AddJobFlowSteps`; el bucket requiere permiso para invocar la función. Las credenciales PostgreSQL van en el archivo privado de EMR.

## Criterio de publicación

Consultar el `StepId` que devuelve la Lambda. Una notificación repetida puede registrar otro step; el bloqueo del driver serializa el trabajo y la comprobación del SHA-256 omite lotes que ya están en `PUBLISHED`. Para recuperar una corrida fallida volver a enviar el evento de la misma versión para que el lanzador genere un nuevo `run_id`. El histórico se reconstruye con la referencia y el Bronze de lotes publicados. Cada intento escribe Silver, Gold y modelo en `ira-evento-v1/runs/<run_id>/`; Bronze queda bajo `ira-evento-v1/bronze/ira/`. Los JSON por corrida quedan bajo `ira-evento-v1/control/` y `ira-evento-v1/results/`.

```bash
aws emr describe-step --cluster-id "$EMR_CLUSTER_ID" --step-id "$EMR_STEP_ID" \
  --query 'Step.Status.State' --output text
```

```sql
SELECT batch_id, file_hash, status, published_run_id
FROM public.lotes
WHERE source = 'ira'
ORDER BY ingest_timestamp DESC;
```

Comprobar `COMPLETED`, el lote en `PUBLISHED`, las métricas del `published_run_id` y las predicciones de la semana objetivo. La evaluación usa el corte fijo 2022/2023 y el mismo conjunto elegible para RF y persistencia. La fila futura utiliza solo rezagos de semanas calendario completas. Los distritos sin los rezagos requeridos quedan fuera de la emisión y el driver registra la cobertura resultante.
