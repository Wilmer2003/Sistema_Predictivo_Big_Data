# Recuperación del lote IRA registrado en EMR

La versión del código cambia a `scripts/ira-evento-v2/`. Bronze, referencias, auditoría, base PostgreSQL y artefactos de corrida siguen aislados bajo `ira-evento-v1`. Se conserva el lote registrado en `public.lotes`.

## Publicar código y permisos

Desde la raíz del repositorio, en Bash:

```bash
set -e
export BUCKET=sistema-predictivo-bigdata-lalibertad
export FUNCTION=bigdata-trigger-pipeline-ira
export CLUSTER=j-0248552GEJW379UUANQ
PREFIX=scripts/ira-evento-v2

for NAME in run_pipeline.py src.zip requirements.txt install_emr_dependencies.sh; do
  aws s3api put-object --bucket "$BUCKET" --key "$PREFIX/$NAME" \
    --body "$PREFIX/$NAME" --if-none-match '*'
done

aws iam put-role-policy --role-name BigDataIraEventoEMR \
  --policy-name IraEventoV2ReadArtifacts \
  --policy-document file://infra/ira_evento_v2_emr_read_policy.json

aws lambda update-function-code --function-name "$FUNCTION" \
  --zip-file "fileb://$PREFIX/lambda.zip" \
  --query '{FunctionName:FunctionName,LastUpdateStatus:LastUpdateStatus}'
aws lambda wait function-updated --function-name "$FUNCTION"
```

El nuevo paquete Lambda fija el prefijo v2 y reutiliza `EMR_PYTHON`, `EMR_PIPELINE_CONFIG_FILE`, `EMR_CLUSTER_NAME`, `EMR_PROJECT_TAG_VALUE`, `S3_BUCKET` e `IRA_INPUT_PREFIX`. El comando de lanzamiento pasa la configuración por ruta y ejecuta `spark-submit --master yarn --deploy-mode client` en el nodo primario. Para una notificación configurada contra un alias o una versión publicada, desplegar el ZIP en una nueva versión y actualizar ese alias antes del replay.

El usuario efectivo del step en el primario debe poder leer el archivo privado y ejecutar el venv. El driver también necesita HDFS operativo, con acceso a su directorio de usuario. Si hace falta comprobarlo en el primario con la identidad del step:

```bash
test -r /etc/sistema-predictivo/ira-evento-v1.env
test -x /opt/sistema-predictivo/ira-evento-v1/venv/bin/python
hdfs getconf -confKey fs.defaultFS
hdfs dfsadmin -report
```

## Reenviar la versión original

Usar la clave y el `VersionId` de la notificación original. La lista permite recuperar el identificador de un objeto que solo tiene una versión. Con varias versiones, usar el identificador exacto del evento previo.

```bash
export IRA_KEY=entrada/ira/IRA_2024_SE26.csv
aws s3api list-object-versions --bucket "$BUCKET" --prefix "$IRA_KEY" \
  --query 'Versions[].{Key:Key,VersionId:VersionId,LastModified:LastModified}' --output table
read -r -p 'VersionId original del CSV: ' IRA_VERSION_ID
export IRA_VERSION_ID

python3 - <<'PY'
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from urllib.parse import quote_plus

bucket, key, version = (os.environ[n] for n in ("BUCKET", "IRA_KEY", "IRA_VERSION_ID"))
if not version or version == "null":
    raise SystemExit("Se requiere el VersionId original.")
with TemporaryDirectory(prefix="ira-replay-") as temp:
    root = Path(temp)
    csv_path = root / "input.csv"
    subprocess.run(
        ["aws", "s3api", "get-object", "--bucket", bucket, "--key", key,
         "--version-id", version, str(csv_path)],
        stdout=subprocess.DEVNULL, check=True,
    )
    if hashlib.sha256(csv_path.read_bytes()).hexdigest() != (
        "e32d515b6328dbd87a4dfdf6f588177c226a9b313df9d376433c3b7599b5e88d"
    ):
        raise SystemExit("La versión elegida no coincide con el SHA-256 del lote registrado.")
    event = {"Records": [{
        "eventSource": "aws:s3",
        "eventName": "ObjectCreated:Put",
        "s3": {"bucket": {"name": bucket}, "object": {
            "key": quote_plus(key), "versionId": version,
        }},
    }]}
    event_path = root / "event.json"
    response_path = root / "response.json"
    event_path.write_text(json.dumps(event), encoding="utf-8")
    metadata = subprocess.check_output(
        ["aws", "lambda", "invoke", "--function-name", os.environ["FUNCTION"],
         "--payload", f"fileb://{event_path}", str(response_path)],
        text=True,
    )
    response = json.loads(response_path.read_bytes())
    if json.loads(metadata).get("FunctionError"):
        raise SystemExit(response.get("errorMessage", "Falló la invocación de Lambda."))
    if response.get("cluster_id") != os.environ["CLUSTER"] or len(response.get("steps", [])) != 1:
        raise SystemExit(f"Respuesta inesperada de Lambda: {response}")
    print(json.dumps(response, indent=2))
PY
```

La identidad operadora necesita `s3:ListBucketVersions`, `s3:GetObjectVersion` y `lambda:InvokeFunction` para esos comandos. El replay conserva la versión del CSV y Lambda genera un `run_id` nuevo. El driver verifica la copia Bronze por SHA-256 y reutiliza el lote `REGISTERED`.

```bash
aws emr describe-step --cluster-id "$CLUSTER" --step-id "$STEP_ID" \
  --query 'Step.Status' --output json
```

En los logs, comprobar `master=yarn`, `deployMode=client` y un `applicationId=application_…`. Los mensajes de cada escritura incluyen destino, archivos, tamaño, esquema y conteo reabierto para Parquet. Para el modelo se comprueba el inventario y se recarga el PipelineModel. Si Spark no puede ver el inventario completo o leer el resultado, el step falla y Serving no confirma `PUBLISHED`.

```sql
SELECT batch_id, status, published_run_id
FROM public.lotes
WHERE batch_id = 'ira_20261203_e32d515b';
```
