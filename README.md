# Sistema Predictivo Big Data

Manual de despliegue y operación del pipeline automatizado de infecciones respiratorias agudas (IRA) en AWS, versión V2.

## Índice

1. [Descripción general del proyecto](#1-descripción-general-del-proyecto)
2. [Arquitectura del sistema](#2-arquitectura-del-sistema)
3. [Tecnologías utilizadas](#3-tecnologías-utilizadas)
4. [Estructura del repositorio](#4-estructura-del-repositorio)
5. [Requisitos previos](#5-requisitos-previos)
6. [Activación de los servicios AWS](#6-activación-de-los-servicios-aws)
7. [Configuración y validación del pipeline automatizado](#7-configuración-y-validación-del-pipeline-automatizado)
8. [Respaldo previo de información](#8-respaldo-previo-de-información)
9. [Preparación del dataset de entrada](#9-preparación-del-dataset-de-entrada)
10. [Ejecución del pipeline automatizado en AWS](#10-ejecución-del-pipeline-automatizado-en-aws)
11. [Verificación de resultados en PostgreSQL](#11-verificación-de-resultados-en-postgresql)
12. [Visualización de resultados en Power BI](#12-visualización-de-resultados-en-power-bi)
13. [Recuperación del estado histórico y apagado](#13-recuperación-del-estado-histórico-y-apagado)
14. [Solución de problemas](#14-solución-de-problemas)
15. [Evidencias de ejecución en AWS](#15-evidencias-de-ejecución-en-aws)

## 1. Descripción general del proyecto

El sistema integra observaciones epidemiológicas y meteorológicas de La Libertad, Perú, para apoyar el seguimiento territorial de IRA en menores de cinco años. Su unidad de análisis es **UBIGEO de seis dígitos, año y semana epidemiológica**. Random Forest estima la semana siguiente y se evalúa frente a persistencia. Los predictores usan los tres rezagos semanales de IRA y siete rezagos climáticos, sin incorporar observaciones de la semana objetivo. La vigilancia de malaria mantiene una publicación descriptiva independiente. [Despliegue de malaria](docs/arquitectura/despliegue_malaria_aws.md)

| Fuente | Procedencia y uso |
|---|---|
| IRA | Extracto histórico del proyecto atribuido a MINSA, con corte en 2024 SE 26. El catálogo público del CDC no acredita la revisión exacta del extracto local. [Diccionario IRA](docs/diccionario_datos/diccionario_ira.md) |
| Clima | Observaciones diarias de estaciones SENAMHI, agregadas por semana calendario epidemiológica. [Diccionario SENAMHI](docs/diccionario_datos/diccionario_senamhi.md) |
| Malaria | Histórico atribuido a MINSA con contrato y Serving independientes. [Contrato Silver](docs/contrato_silver_malaria.md) |

La ejecución histórica comprobada de V2 fue un **replay del evento S3 original** de un lote real parcial de SE 26. Produjo un pronóstico para SE 27. Este manual documenta una prueba de **carga directa** con un lote **sintético de SE 27** y objetivo SE 28. La carga directa y su recuperación todavía no se han validado de extremo a extremo en AWS.

## 2. Arquitectura del sistema

### 2.1. Arquitectura general

```mermaid
flowchart LR
    O["Operador con AWS CloudShell"] --> S["Amazon S3: entrada versionada"]
    S --> L["AWS Lambda: despacho"]
    L --> E["Amazon EMR: procesamiento Apache Spark"]
    E --> A["Amazon S3: datos y artefactos"]
    E --> R["Amazon RDS PostgreSQL: Serving"]
    R --> P["Power BI Desktop: Importar y actualizar manualmente"]
```

### 2.2. Despliegue en AWS

```mermaid
flowchart LR
    CS["AWS CloudShell"] --> S3["Amazon S3"]
    S3 --> L["AWS Lambda"]
    L -->|Logs de la función| CW["Amazon CloudWatch Logs"]
    I["AWS IAM"] -.->|Rol Lambda| L
    I -.->|Rol de servicio y perfil EC2| EMR
    subgraph V["VPC del proyecto"]
        EMR["Amazon EMR en EC2: Spark, YARN y HDFS"]
        DB["Amazon RDS PostgreSQL"]
        EMR -->|Publicación transaccional| DB
        VPN["Asociación de AWS Client VPN"]
        VPN -->|PostgreSQL con TLS| DB
    end
    L -->|API AddJobFlowSteps| EMR
    EMR -->|Lectura y escritura de artefactos| S3
    C["pgAdmin y Power BI Desktop"] --> VPN
```

### 2.3. Flujo del pipeline automatizado

```mermaid
flowchart TD
    U["put-object crea una versión nueva"] --> N["Notificación S3 ObjectCreated"]
    N --> L["Lambda valida clave y VersionId"]
    L --> E["EMR ejecuta Spark sobre YARN en modo client"]
    E --> B["Bronze: SHA-256 y registro del lote"]
    B --> Q{"Hash ya publicado"}
    Q -->|Sí| Z["Omisión idempotente"]
    Q -->|No| I["Silver: validación y reconstrucción histórica"]
    I --> G["Gold: integración y rezagos semanales"]
    G --> M["Random Forest, evaluación y pronóstico t+1"]
    M --> A["Commit en HDFS y verificación de artefactos en S3"]
    A --> R["Serving en RDS y estado PUBLISHED"]
    R --> P["Actualización manual de Power BI"]
```

El commit en HDFS y la verificación en S3 se aplican también a Silver y Gold antes de que las etapas dependientes avancen.

### 2.4. Arquitectura Medallion

```mermaid
flowchart LR
    subgraph E["Cómputo en EMR"]
        B["Ingesta y control"]
        S["Limpieza y validación"]
        G["Integración y dimensiones"]
        M["Random Forest y pronóstico"]
        B --> S --> G --> M
    end
    subgraph A["Almacenamiento en S3"]
        BR["Bronze: CSV por hash"]
        RF["Referencias históricas"]
        SI["Silver: Parquet"]
        GO["Gold: hechos, dimensiones y características"]
        AR["Modelo, pronósticos y métricas"]
    end
    B --> BR
    BR --> S
    RF --> S
    RF --> G
    S --> SI --> G
    G --> GO --> M
    M --> AR
    M --> R["Serving: Amazon RDS PostgreSQL"]
```

| Recurso | Ubicación en el bucket |
|---|---|
| Entrada | `entrada/ira/` |
| Código V2 | `scripts/ira-evento-v2/` |
| Bootstrap que sigue en uso | `scripts/ira-evento-v1/bootstrap_ira_evento.sh` |
| Referencias | `ira-evento-v1/referencia/ira/` y `ira-evento-v1/referencia/senamhi/` |
| Bronze | `ira-evento-v1/bronze/ira/sha256=<hash>/lote.csv` |
| Silver, Gold, predicciones y modelo | `ira-evento-v1/runs/<run_id>/` |
| Control y métricas | `ira-evento-v1/control/runs/<run_id>/` y `ira-evento-v1/results/estadisticas/runs/<run_id>/` |

## 3. Tecnologías utilizadas

| Tecnología | Versión o configuración verificable | Función |
|---|---|---|
| AWS CLI y AWS CloudShell | AWS CLI v2 en `us-east-1` | Operación y carga versionada |
| Amazon S3 y AWS Lambda | Versionado requerido. Lambda `bigdata-trigger-pipeline-ira` con paquete V2 | Entrada, notificación, despacho y almacenamiento |
| Amazon EMR en EC2 | `emr-7.14.0` | Ejecución del step distribuido |
| Apache Hadoop | 3.4.2, con YARN y HDFS | Gestión de recursos y commit de archivos |
| Apache Spark, PySpark y MLlib | Spark 3.5.8 en EMR | Procesamiento, Random Forest y evaluación |
| Python, Boto3 y psycopg2 | Dependencias en [requirements.txt](scripts/ira-evento-v2/requirements.txt). El bootstrap crea el venv con el Python del nodo. | Orquestación, operaciones AWS y acceso a PostgreSQL |
| Amazon RDS PostgreSQL | Base `ira_evento_v1`, TLS `verify-full` | Serving, lotes y métricas |
| AWS IAM, Systems Manager, CloudWatch y Client VPN | Roles separados, SecureString del driver, logs Lambda y acceso privado | Identidad, secretos, observabilidad y red |
| pgAdmin 4 y Power BI Desktop | Power BI en modo Importar | Verificación, respaldos y visualización manual |

Los números de versión de Hadoop y Spark corresponden al [release de EMR 7.14.0](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-7140-release.html). Las versiones menores de PostgreSQL, Python y las herramientas cliente pueden consultarse en los respectivos entornos.

## 4. Estructura del repositorio

Árbol resumido de rutas versionadas relevantes para AWS:

```text
Sistema_Predictivo_Big_Data/
├── README.md
├── lambda_function.py
├── requirements.txt
├── .github/                       # Integración continua y plantillas
├── data/README.md                 # Acceso y procedencia de los datos
├── docs/
│   ├── arquitectura/              # Arquitectura y operación complementaria
│   ├── diccionario_datos/         # Diccionarios de las fuentes
│   └── evidencias/                # Capturas y resultados de referencia
├── infra/                        # IAM, SQL de IRA, empaquetado y guías AWS
├── powerbi/                      # Guías de conexión y actualización
├── scripts/
│   ├── ira-evento-v1/             # Bootstrap y dependencias que usa el bootstrap
│   └── ira-evento-v2/             # Lanzador, src.zip, lambda.zip y dependencias
├── src/
│   ├── common/                    # Configuración, Spark y validación de artefactos
│   ├── ingestion/                 # Bronze y control de lotes
│   ├── preprocessing/             # Silver
│   ├── integration/               # Gold, dimensiones y variables
│   ├── modeling/                  # Random Forest, persistencia e inferencia
│   ├── orchestration/             # Entrada y coordinación de IRA V2
│   └── serving/                   # Esquema y publicación PostgreSQL
└── tests/                        # Pruebas del proyecto
```

El PBIX de trabajo y el CSV de esta prueba se obtienen por los canales autorizados del proyecto. No se presuponen al clonar Git. [Distribución de datos](data/README.md) · [Guía Power BI](powerbi/README.md)

## 5. Requisitos previos

**Objetivo.** Contar con infraestructura desplegada y acceso operativo antes de reactivar servicios. **Entorno.** Consola AWS, CloudShell y equipo cliente.

| Previamente desplegado | Activar o comprobar para esta sesión |
|---|---|
| Bucket `sistema-predictivo-bigdata-lalibertad` versionado, artefactos V2 y referencias Parquet de IRA y SENAMHI | Acceso a CloudShell en `us-east-1`, CSV y manifiesto de [la sección 9](#9-preparación-del-dataset-de-entrada) |
| Lambda `bigdata-trigger-pipeline-ira` y notificación S3 | Estado de Lambda y configuración del disparador |
| RDS `bigdata-postgres`, base `ira_evento_v1`, esquema SQL y roles PostgreSQL | RDS disponible, Client VPN conectada, pgAdmin 4 y Power BI Desktop |
| VPC, subred, grupos de seguridad, roles IAM y plantilla del clúster exitoso | Clúster EMR creado o clonado, acceso HDFS y bootstrap finalizado |

El operador necesita permisos de consulta, CloudWatch Logs, carga S3, registro de steps y las acciones de ciclo de vida autorizadas. Lambda requiere `ListClusters`, `DescribeCluster`, `AddJobFlowSteps` y escritura de logs. El perfil `BigDataIraEventoEMR` usa [la política de datos IRA](infra/ira_evento_emr_policy.json) y [la lectura del código V2](infra/ira_evento_v2_emr_read_policy.json), más el acceso a SSM y al descifrado del parámetro del driver cuando corresponda. El rol de servicio EMR se conserva al clonar. La red debe permitir EMR y Client VPN hacia RDS por TLS y acceso a los orígenes del bootstrap. Mantener credenciales fuera de Git y del historial de comandos.

Para un despliegue inicial, aplicar [el esquema PostgreSQL](src/serving/schema.sql) y [la migración y permisos de IRA](infra/ira_evento_postgres.sql) en la base aislada y publicar los artefactos siguiendo únicamente [la instalación V2](infra/ira_evento_v2_aws.md#publicar-código-y-permisos). Las referencias privadas se preparan antes de ejecutar. **Criterio para continuar.** Recursos y permisos disponibles, ventana operativa acordada y cargas reales pausadas hasta verificar la recuperación de esta prueba sintética.

## 6. Activación de los servicios AWS

### Paso 6.1. Activar Amazon RDS

**Objetivo.** Dejar `bigdata-postgres` disponible. **Entorno.** AWS CloudShell en `us-east-1`.

Consultar primero el estado. Ejecutar el inicio únicamente si devuelve `stopped`. El waiter consulta el estado hasta que la instancia queda disponible.

```bash
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
aws rds describe-db-instances --db-instance-identifier bigdata-postgres --region us-east-1 \
  --query 'DBInstances[0].DBInstanceStatus' --output text
# Solo si el estado es stopped:
aws rds start-db-instance --db-instance-identifier bigdata-postgres --region us-east-1
aws rds wait db-instance-available --db-instance-identifier bigdata-postgres --region us-east-1
aws rds describe-db-instances --db-instance-identifier bigdata-postgres --region us-east-1 \
  --query 'DBInstances[0].DBInstanceStatus' --output text
```

**Resultado esperado y criterio para continuar.** Estado `available`. Si está `starting`, usar el waiter y la consulta final.

### Paso 6.2. Activar AWS Client VPN

**Objetivo.** Recuperar el acceso privado a PostgreSQL. **Entorno.** AWS CloudShell y AWS VPN Client en el equipo cliente.

Obtener de la consola del proyecto el endpoint y la subred autorizados. Consultar las asociaciones. Asociar únicamente si falta la subred aprobada. El segundo comando solicita la asociación y el tercero permite comprobar que se completó.

```bash
read -r -p 'ID del endpoint Client VPN: ' VPN_ENDPOINT_ID
read -r -p 'ID de la subred autorizada: ' VPN_SUBNET_ID
aws ec2 describe-client-vpn-target-networks --client-vpn-endpoint-id "$VPN_ENDPOINT_ID" --region us-east-1
# Solo si falta la asociación de la subred autorizada:
aws ec2 associate-client-vpn-target-network --client-vpn-endpoint-id "$VPN_ENDPOINT_ID" \
  --subnet-id "$VPN_SUBNET_ID" --region us-east-1
aws ec2 describe-client-vpn-target-networks --client-vpn-endpoint-id "$VPN_ENDPOINT_ID" --region us-east-1 \
  --query 'ClientVpnTargetNetworks[].{Asociacion:AssociationId,Subred:TargetNetworkId,Estado:Status.Code}'
```

**Resultado esperado y criterio para continuar.** Subred esperada en `associated`, rutas y autorizaciones vigentes, y perfil de AWS VPN Client conectado. Si la asociación se retiró anteriormente, restaurar las rutas manuales registradas con sus destinos originales.

### Paso 6.3. Conectar pgAdmin a PostgreSQL

**Objetivo.** Verificar el acceso privado y la base correcta. **Entorno.** AWS VPN Client y pgAdmin 4.

1. Conectar el perfil autorizado en AWS VPN Client.
2. Abrir pgAdmin y conectar al servidor registrado con el DNS de `bigdata-postgres`, puerto de la instancia y el rol autorizado. Usar TLS y la CA correspondiente. Introducir credenciales en el cliente.
3. Expandir **Databases → ira_evento_v1**, abrir **Query Tool** y ejecutar la consulta. Confirma la base y la identidad de la sesión.

```sql
SELECT current_database() AS base, current_user AS usuario;
```

**Resultado esperado y criterio para continuar.** `base = ira_evento_v1` y rol autorizado. Mantener la VPN conectada.

### Paso 6.4. Crear o clonar Amazon EMR

**Objetivo.** Recuperar la configuración exitosa sin reutilizar un ID previo. **Entorno.** Consola EMR y CloudShell.

Clonar el último clúster exitoso en la consola y desactivar la copia de steps. Para creación manual, reproducir la misma configuración. Recuperar los valores privados desde la configuración del clúster original.

| Campo | Valor |
|---|---|
| Nombre y región | `bigdata-lalibertad-emr-r6`, `us-east-1` |
| Release y aplicaciones | `emr-7.14.0`, Hadoop 3.4.2, Spark 3.5.8 |
| Grupos de instancias | Principal: 1 `m5.xlarge`. Core: 1 `m5.xlarge`. Task: 0. |
| Red, IAM y logs | Conservar VPC y subred, grupos de seguridad, rol de servicio y URI S3 de logs del clúster exitoso. El README no fija sus identificadores privados. |
| Perfil y etiqueta | `BigDataIraEventoEMR`, `Proyecto=BigDataLaLibertad` |
| Bootstrap | `s3://sistema-predictivo-bigdata-lalibertad/scripts/ira-evento-v1/bootstrap_ira_evento.sh` |
| Argumentos del bootstrap | En orden: `us-east-1`, DNS de RDS, usuario Linux efectivo del driver y el puerto del clúster original si se especificó. El valor predeterminado del script es `5432`. Conservar el usuario efectivo y los valores exactos de la acción original. |

`STARTING` indica aprovisionamiento. `BOOTSTRAPPING` indica preparación de los nodos. `WAITING` indica que el clúster está disponible para recibir el step. Usar los comandos siguientes para seleccionar el único clúster activo que coincide **por nombre y etiqueta**. Luego verificar la topología y la acción bootstrap.

```bash
seleccionar_cluster_ira() {
  local candidates id info
  local -a matches=()
  candidates="$(aws emr list-clusters --region us-east-1 \
    --cluster-states STARTING BOOTSTRAPPING RUNNING WAITING \
    --query "Clusters[?Name=='bigdata-lalibertad-emr-r6'].Id" --output json)" || return 1
  while IFS= read -r id; do
    info="$(aws emr describe-cluster --cluster-id "$id" --region us-east-1 --output json)" || return 1
    if jq -e '.Cluster.Tags | any(.Key == "Proyecto" and .Value == "BigDataLaLibertad")' <<< "$info" >/dev/null; then
      matches+=("$id")
    fi
  done < <(jq -r '.[]' <<< "$candidates")
  if [ "${#matches[@]}" -ne 1 ]; then
    printf '%s\n' 'Debe existir un único clúster activo con nombre y etiqueta esperados.' >&2
    return 1
  fi
  aws emr describe-cluster --cluster-id "${matches[0]}" --region us-east-1 \
    --query 'Cluster.Status.State' --output text | grep -qx WAITING || return 1
  printf '%s\n' "${matches[0]}"
}
unset CLUSTER_ID
CLUSTER_ID="$(seleccionar_cluster_ira)" && export CLUSTER_ID
: "${CLUSTER_ID:?Clúster no seleccionado; comprobar estado y etiqueta}"
aws emr describe-cluster --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query 'Cluster.{Name:Name,State:Status.State,Release:ReleaseLabel,ServiceRole:ServiceRole,Network:Ec2InstanceAttributes,Tags:Tags,LogUri:LogUri}'
aws emr list-instance-groups --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query 'InstanceGroups[].{Role:InstanceGroupType,Type:InstanceType,Count:RequestedInstanceCount}'
aws emr list-bootstrap-actions --cluster-id "$CLUSTER_ID" --region us-east-1
```

**Resultado esperado y criterio para continuar.** `CLUSTER_ID` corresponde al clúster nuevo en `WAITING` con release, perfil, etiqueta, instancias y bootstrap comprobados. Mantener la misma sesión de CloudShell. [Clonación de clústeres EMR](https://docs.aws.amazon.com/emr/latest/ManagementGuide/clone-console.html)

## 7. Configuración y validación del pipeline automatizado

### Paso 7.1. Configurar el límite temporal de procesamiento

**Objetivo.** Habilitar SE 27 sin cambiar la primera semana del histórico, el código ni los artefactos. **Entorno.** AWS CloudShell.

El [bootstrap](scripts/ira-evento-v1/bootstrap_ira_evento.sh) instala el archivo privado con límite 26. El siguiente comando reconstruye el procedimiento administrativo con `add-steps`. Python genera el JSON del step y `command-runner.jar` ejecuta el bloque en el nodo primario. El bloque comprueba que exista exactamente una línea válida, modifica exclusivamente `IRA_EVENT_MAX_WEEK_2024` dentro del archivo y conserva sus permisos al escribir sobre el mismo archivo. El único valor impreso es el límite. El waiter y `list-steps` verifican el step administrativo por su ID.

```bash
: "${CLUSTER_ID:?Falta el ID nuevo}"
STEP_JSON="$(python3 - <<'PY'
import json

script = r"""
set -eu
sudo -n python3 - <<'CONFIG_PY'
from pathlib import Path
import os
import re

path = Path("/etc/sistema-predictivo/ira-evento-v1.env")
with path.open("r+b") as config:
    before = config.read()
    after, count = re.subn(
        rb"(?m)^IRA_EVENT_MAX_WEEK_2024=(?:'26'|'27'|26|27)(?=\r?$)",
        b"IRA_EVENT_MAX_WEEK_2024='27'",
        before,
    )
    if count != 1:
        raise SystemExit("No se encontró una única línea de límite válida.")
    if after != before:
        config.seek(0)
        config.write(after)
        config.truncate()
        config.flush()
        os.fsync(config.fileno())
print("IRA_EVENT_MAX_WEEK_2024=27")
CONFIG_PY
"""
print(json.dumps([{
    "Name": "CONFIGURACION-DEMO-SE27",
    "Type": "CUSTOM_JAR",
    "ActionOnFailure": "CONTINUE",
    "Jar": "command-runner.jar",
    "Args": ["bash", "-c", script],
}]))
PY
)"
CONFIG_STEP_ID="$(aws emr add-steps --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --steps "$STEP_JSON" --query 'StepIds[0]' --output text)"
aws emr wait step-complete --cluster-id "$CLUSTER_ID" --step-id "$CONFIG_STEP_ID" --region us-east-1
aws emr list-steps --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query "Steps[?Id=='$CONFIG_STEP_ID'].{Id:Id,Nombre:Name,Estado:Status.State}" --output table
```

**Resultado esperado y criterio para continuar.** `CONFIGURACION-DEMO-SE27` en `COMPLETED`. Si falla, revisar los logs del step y el permiso de la identidad efectiva del driver. Evitar imprimir el archivo de configuración. [command-runner.jar](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-commandrunner.html)

### Paso 7.2. Configurar la terminación automática

**Objetivo.** Limitar el tiempo ocioso del clúster. **Entorno.** AWS CloudShell.

El primer comando configura el umbral. El segundo lee la política efectiva. `21600` segundos equivalen a seis horas de inactividad. EMR sigue generando costos mientras permanece activo.

```bash
aws emr put-auto-termination-policy --cluster-id "$CLUSTER_ID" --auto-termination-policy IdleTimeout=21600 --region us-east-1
aws emr get-auto-termination-policy --cluster-id "$CLUSTER_ID" --region us-east-1
```

**Resultado esperado y criterio para continuar.** `IdleTimeout` igual a `21600`. [Política de terminación automática](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-auto-termination-policy.html)

### Paso 7.3. Verificar AWS Lambda

**Objetivo.** Confirmar que la función desplegada apunta al entorno V2. **Entorno.** AWS CloudShell.

La consulta proyecta solo el estado, la huella del código y los parámetros necesarios. El prefijo efectivo `scripts/ira-evento-v2` está fijado por `ARTIFACT_PREFIX` en [lambda_function.py](lambda_function.py). `EMR_SCRIPTS_PREFIX` es informativo en V2 y puede no existir. Para comprobar el paquete desplegado, comparar `CodeSha256` con la salida del segundo comando, ejecutado desde una copia del repositorio.

```bash
aws lambda get-function-configuration --function-name bigdata-trigger-pipeline-ira \
  --region us-east-1 \
  --query '{State:State,Update:LastUpdateStatus,Handler:Handler,CodeSha256:CodeSha256,Bucket:Environment.Variables.S3_BUCKET,Input:Environment.Variables.IRA_INPUT_PREFIX,Cluster:Environment.Variables.EMR_CLUSTER_NAME,Project:Environment.Variables.EMR_PROJECT_TAG_VALUE,Prefix:Environment.Variables.EMR_SCRIPTS_PREFIX,Python:Environment.Variables.EMR_PYTHON,ConfigFile:Environment.Variables.EMR_PIPELINE_CONFIG_FILE}'
openssl dgst -sha256 -binary scripts/ira-evento-v2/lambda.zip | openssl base64 -A
aws s3 ls s3://sistema-predictivo-bigdata-lalibertad/scripts/ira-evento-v2/ --region us-east-1
```

**Resultado esperado y criterio para continuar.** `Active`, `Successful`, handler `lambda_function.lambda_handler`, clúster `bigdata-lalibertad-emr-r6`, etiqueta `BigDataLaLibertad`, bucket y entrada correctos. Verificar `/opt/sistema-predictivo/ira-evento-v1/venv/bin/python` y `/etc/sistema-predictivo/ira-evento-v1.env` como rutas del driver. El listado debe incluir `run_pipeline.py` y `src.zip` de V2. Si el disparador apunta a un alias, comprobar el código de la versión efectiva.

### Paso 7.4. Verificar el disparador S3

**Objetivo.** Confirmar la ruta automática sin invocar Lambda. **Entorno.** AWS CloudShell.

El comando consulta la configuración de notificaciones del bucket.

```bash
aws s3api get-bucket-notification-configuration --bucket sistema-predictivo-bigdata-lalibertad --region us-east-1 --output json
```

**Resultado esperado y criterio para continuar.** Evento `s3:ObjectCreated:*`, prefijo `entrada/ira/`, sufijo `.csv` y destino `bigdata-trigger-pipeline-ira` o su alias autorizado. S3 notificará a Lambda automáticamente al crear un objeto que cumpla esos filtros.

## 8. Respaldo previo de información

### Paso 8.1. Respaldar PostgreSQL

**Objetivo.** Preservar el estado histórico previo al lote sintético. **Entorno.** pgAdmin y PowerShell en el equipo cliente.

En pgAdmin seleccionar **Databases → ira_evento_v1**, clic derecho, **Backup…**. Indicar un archivo privado llamado `ira_evento_v1_antes_demo.backup`, formato **Custom**, con esquema y datos completos. Ejecutar **Backup** y revisar que el proceso termine correctamente. Guardar los conteos y los identificadores de publicación históricos con las consultas de [la sección 11](#11-verificación-de-resultados-en-postgresql). En PowerShell, ingresar la ruta efectiva y comprobar la existencia y el tamaño.

```powershell
$BackupPath = Read-Host 'Ruta completa de ira_evento_v1_antes_demo.backup'
Test-Path -LiteralPath $BackupPath -PathType Leaf
Get-Item -LiteralPath $BackupPath | Select-Object Name, Length, LastWriteTime
```

**Resultado esperado y criterio para continuar.** Proceso exitoso, `True`, archivo con tamaño mayor que cero y línea base registrada. La existencia del backup no demuestra que pueda restaurarse. Mantener pausadas las ingestas reales.

### Paso 8.2. Inventariar versiones S3

**Objetivo.** Registrar el estado de las referencias, datos y artefactos antes de la carga. **Entorno.** AWS CloudShell.

Consultar el versionado y exportar en archivos privados el inventario de IRA y el de la clave de entrada. El inventario permite identificar claves, versiones, versiones vigentes y marcadores de borrado. Validar la lectura de ambos JSON antes de continuar.

```bash
umask 077
aws s3api get-bucket-versioning --bucket sistema-predictivo-bigdata-lalibertad --region us-east-1 --query Status --output text
aws s3api list-object-versions --bucket sistema-predictivo-bigdata-lalibertad --prefix ira-evento-v1/ --region us-east-1 --output json > ~/inventario_s3_antes_demo.json
aws s3api list-object-versions --bucket sistema-predictivo-bigdata-lalibertad \
  --prefix entrada/ira/IRA_2024_SE27_SINTETICO_DEMO.csv --region us-east-1 \
  --output json > ~/inventario_entrada_antes_demo.json
test -s ~/inventario_s3_antes_demo.json && test -s ~/inventario_entrada_antes_demo.json
jq -e 'type == "object"' ~/inventario_s3_antes_demo.json ~/inventario_entrada_antes_demo.json
jq -e --arg key entrada/ira/IRA_2024_SE27_SINTETICO_DEMO.csv \
  '[.Versions[]?, .DeleteMarkers[]?] | all(.Key != $key)' ~/inventario_entrada_antes_demo.json
```

**Resultado esperado y criterio para continuar.** Versionado `Enabled`, ambos inventarios legibles y clave de entrada sin versiones ni marcadores para esta primera carga. Un respaldo preserva información para recuperar. La corrida sintética usa la base compartida y, si publica, integra sus observaciones al histórico que reconstruye V2. El respaldo no proporciona aislamiento.

## 9. Preparación del dataset de entrada

**Objetivo.** Usar el archivo sintético documentado con los bytes exactos. **Entorno.** Equipo cliente.

La copia local del equipo está en `data/lotes_demo/presentacion/` y contiene `IRA_2024_SE27_SINTETICO_DEMO.csv` y `manifiesto_IRA_2024_SE27_SINTETICO_DEMO.json`. Ambos archivos están fuera de Git. Solicitar al custodio del proyecto las dos copias exactas por los canales autorizados de [distribución de datos](data/README.md). La revisión no contiene un generador versionado que reproduzca el mismo archivo byte a byte. Para este procedimiento usar la copia entregada y verificar su SHA-256.

El lote toma los encabezados y la geografía de `IRA_2024_SE26.csv`, selecciona distritos observados también en SE 25 y genera conteos simulados con semilla `202427` sin tomar los conteos reales como entrada. El manifiesto documenta método, origen, conteos, integridad y cobertura climática. Mantenerlo fuera del prefijo de ingesta.

| Atributo | Valor comprobado |
|---|---|
| Observación de prueba | 2024 SE 27, 69 filas y 69 distritos |
| Total de IRA sintético en menores de cinco años | 1.788 |
| Formato | UTF-8 sin BOM, delimitador `;`, una fila por UBIGEO |
| Semana objetivo | 2024 SE 28. El conteo de pronósticos se confirma al publicar. |
| SHA-256 | `c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669` |

```text
Departamento;Provincia;Distrito;Ano;Semana_Epidemiologica;Codigo_Departamento;Codigo_Ubigeo;IRA_menores_2_meses;IRA_2_a_11_meses;IRA_1_a_4_anos;Neumonia_menores_2_meses;Neumonia_2_a_11_meses;Neumonia_1_a_4_anos;Defunciones
```

**Resultado esperado y criterio para continuar.** CSV y manifiesto obtenidos, orden original intacto y lote aceptable para el validador con límite 27. El historial real publicado termina en SE 26, condición de continuidad para este lote.

## 10. Ejecución del pipeline automatizado en AWS

### Paso 10.1. Abrir AWS CloudShell

**Objetivo.** Operar en la región y sesión correctas. **Entorno.** Consola AWS y CloudShell.

Seleccionar **US East (N. Virginia)** en la consola y abrir CloudShell desde la barra superior. Mantener el `CLUSTER_ID` seleccionado en el paso 6.4 o volver a identificarlo con ese procedimiento. La consulta confirma el clúster de destino.

```bash
: "${CLUSTER_ID:?Repetir la selección del paso 6.4}"
aws emr describe-cluster --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query 'Cluster.{Name:Name,State:Status.State}' --output table
```

**Resultado esperado y criterio para continuar.** Clúster esperado disponible y step administrativo en `COMPLETED`.

### Paso 10.2. Transferir el CSV

**Objetivo.** Dejar la copia aprobada disponible en la terminal. **Entorno.** Interfaz de AWS CloudShell.

Seleccionar **Acciones → Cargar archivo → Seleccionar archivo**, elegir `IRA_2024_SE27_SINTETICO_DEMO.csv` y esperar la confirmación. Esta transferencia solo coloca el archivo en `$HOME` de CloudShell.

**Resultado esperado y criterio para continuar.** Transferencia completada. El disparador S3 se activa recién en el paso 10.4.

### Paso 10.3. Verificar el archivo transferido

**Objetivo.** Comprobar integridad antes de crear el objeto. **Entorno.** AWS CloudShell.

`ls` muestra si el archivo existe y su tamaño. `sha256sum` calcula el hash de los bytes que se van a cargar.

```bash
ls -lh ~/IRA_2024_SE27_SINTETICO_DEMO.csv
sha256sum ~/IRA_2024_SE27_SINTETICO_DEMO.csv
```

**Resultado esperado y criterio para continuar.** Archivo no vacío con SHA-256 `c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669`. Si difiere, recuperar la copia original y comprobarla de nuevo.

### Paso 10.4. Ejecutar la ingesta

**Objetivo.** Crear una versión nueva que inicie el pipeline automatizado. **Entorno.** AWS CloudShell.

Ejecutar el siguiente comando únicamente después de completar la configuración, el respaldo y la verificación del CSV.

```bash
aws s3api put-object \
  --region us-east-1 \
  --bucket sistema-predictivo-bigdata-lalibertad \
  --key entrada/ira/IRA_2024_SE27_SINTETICO_DEMO.csv \
  --body "$HOME/IRA_2024_SE27_SINTETICO_DEMO.csv" \
  --content-type text/csv \
  --if-none-match '*'
```

| Argumento | Función |
|---|---|
| `--region` | Selecciona `us-east-1`. |
| `--bucket` | Indica el bucket que tiene la notificación. |
| `--key` | Define el nombre del objeto bajo `entrada/ira/` y con sufijo `.csv`. |
| `--body` | Toma el contenido del CSV transferido a `$HOME`. |
| `--content-type` | Identifica el objeto como CSV. |
| `--if-none-match '*'` | Impide reemplazar un objeto vigente con esa clave. Un conflicto devuelve 412. |

**Resultado esperado y criterio para continuar.** S3 crea el objeto y devuelve `ETag` e identificador de versión `VersionId` en el bucket versionado. Registrar el `VersionId`. El `ETag` no sustituye al SHA-256 verificado. La carga correcta desencadena la notificación, cuya ejecución se comprueba en los pasos siguientes. [Referencia de PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)

### Paso 10.5. Verificar el objeto en S3

**Objetivo.** Comprobar la versión exacta que emitió el evento. **Entorno.** AWS CloudShell.

Ingresar el `VersionId` de la carga. `head-object` lee metadatos sin descargar el archivo.

```bash
read -r -p 'VersionId devuelto por put-object: ' IRA_VERSION_ID
: "${IRA_VERSION_ID:?Falta el VersionId de la carga}"
aws s3api head-object --region us-east-1 \
  --bucket sistema-predictivo-bigdata-lalibertad \
  --key entrada/ira/IRA_2024_SE27_SINTETICO_DEMO.csv \
  --version-id "$IRA_VERSION_ID" \
  --query '{Bytes:ContentLength,Fecha:LastModified,Version:VersionId,ETag:ETag,Tipo:ContentType}'
```

**Resultado esperado y criterio para continuar.** Versión idéntica a la devuelta por `put-object`, tamaño igual al CSV local, fecha correspondiente a la carga y tipo `text/csv`.

### Paso 10.6. Verificar la activación automática de Lambda

**Objetivo.** Confirmar que el evento S3 generó el despacho. **Entorno.** AWS CloudShell.

Consultar los logs recientes y correlacionar por hora de carga. El handler registra una línea con `IRA cluster=… step=… run=…`.

```bash
aws logs tail /aws/lambda/bigdata-trigger-pipeline-ira --since 10m --region us-east-1
```

**Resultado esperado y criterio para continuar.** Aparecen un step y un `run_id` nuevos para el clúster seleccionado. Guardarlos. Si faltan, seguir la [sección 14](#14-solución-de-problemas). Invocar Lambda manualmente no acredita la activación automática de esta carga.

### Paso 10.7. Monitorizar Amazon EMR

**Objetivo.** Seguir el trabajo de procesamiento hasta su estado final. **Entorno.** AWS CloudShell y consola EMR.

Listar los steps y tomar el ID registrado por Lambda para `ira-<run_id>`. `CONFIGURACION-DEMO-SE27` es un step administrativo separado. La consulta de detalle muestra el estado y, cuando existe, su motivo.

```bash
aws emr list-steps --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query 'Steps[].{Id:Id,Nombre:Name,Estado:Status.State}' --output table
read -r -p 'StepId de procesamiento registrado por Lambda: ' STEP_ID
aws emr describe-step --cluster-id "$CLUSTER_ID" --step-id "$STEP_ID" --region us-east-1 \
  --query 'Step.{Name:Name,Status:Status}' --output json
```

| Estado | Interpretación |
|---|---|
| `PENDING` | Step aceptado, en cola. |
| `RUNNING` | Procesamiento en ejecución. |
| `COMPLETED` | Step finalizado con salida exitosa. También puede significar omisión idempotente. |
| `FAILED` | Consultar la causa y los logs de ese step. |

**Resultado esperado y criterio para continuar.** El step correcto queda `COMPLETED`. Confirmar aparte que el lote publicó con su `run_id`.

### Paso 10.8. Comprobar el procesamiento interno

**Objetivo.** Relacionar los logs con las etapas que ejecuta el step. **Entorno.** Consola EMR y AWS CloudShell.

| Etapa automática | Comportamiento |
|---|---|
| Bronze | Lee la versión de entrada, valida el CSV, calcula SHA-256 y registra o recupera el lote. Omite un hash ya publicado. |
| Silver | Limpia y combina la referencia con los lotes publicados y el corte entrante. Comprueba continuidad semanal. |
| Gold | Integra IRA y clima por semana, materializa las dimensiones y los hechos y construye rezagos calendario. |
| Machine Learning | Entrena Random Forest, evalúa frente a persistencia, recarga el modelo verificado y genera el pronóstico t+1. |
| Serving | Publica métricas y confirma hechos, dimensiones, predicciones y `PUBLISHED` según el contrato de publicación. Las métricas se registran antes de la transacción final. |

En los logs verificar `master=yarn`, `deployMode=client` y una aplicación `application_…`. El commit intermedio ocurre en HDFS; el driver comprueba archivos, tamaños, esquemas y conteos en S3. Listar las salidas del `run_id` nuevo.

```bash
read -r -p 'run_id asociado al step: ' RUN_ID
aws s3 ls "s3://sistema-predictivo-bigdata-lalibertad/ira-evento-v1/runs/$RUN_ID/" --region us-east-1 --recursive
aws s3 ls "s3://sistema-predictivo-bigdata-lalibertad/ira-evento-v1/control/runs/$RUN_ID/" --region us-east-1 --recursive
aws s3 ls "s3://sistema-predictivo-bigdata-lalibertad/ira-evento-v1/results/estadisticas/runs/$RUN_ID/" --region us-east-1 --recursive
```

**Resultado esperado y criterio para continuar.** Artefactos del intento identificados por el `run_id` correcto. Las fases se encadenan dentro del mismo step. La verificación final se realiza en PostgreSQL.

## 11. Verificación de resultados en PostgreSQL

**Objetivo.** Verificar Serving y guardar los resultados de la corrida. **Entorno.** pgAdmin 4 con Client VPN conectada. Abrir **Databases → ira_evento_v1 → Query Tool** y ejecutar las consultas en orden. Las tablas proceden de [schema.sql](src/serving/schema.sql). La [migración IRA](infra/ira_evento_postgres.sql) añade `published_run_id`.

### Paso 11.1. Confirmar el estado del lote

Consultar por el hash del CSV para distinguirlo de otros lotes.

```sql
SELECT status
FROM public.lotes
WHERE file_hash = 'c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669';
```

**Resultado esperado y criterio para continuar.** Una fila en `PUBLISHED`. `REGISTERED`, `PROCESSED_SILVER` o `PROCESSED_GOLD` indican estado intermedio.

### Paso 11.2. Correlacionar archivo, hash, lote y corrida

Consultar la identidad del lote publicado. `run_id` es un alias de `published_run_id`.

```sql
SELECT file_name, file_hash AS sha256, batch_id, published_run_id AS run_id
FROM public.lotes
WHERE file_hash = 'c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669'
  AND status = 'PUBLISHED';
```

**Resultado esperado y criterio para continuar.** Nombre y SHA-256 del CSV preparado, un `batch_id` y un `run_id` que coincide con el log Lambda.

### Paso 11.3. Inspeccionar registros Gold

Examinar las filas de observación publicadas para la SE 27. El orden permite cotejar los distritos y sus casos.

```sql
SELECT ubigeo, tiempo_id, ano, semana_epidemiologica, ira_total_menores_5
FROM public.fact_vigilancia_clima
WHERE ano = 2024 AND semana_epidemiologica = 27
ORDER BY ubigeo;
```

**Resultado esperado y criterio para continuar.** Filas de la semana cargada y claves territoriales del CSV. Comparar con el manifiesto antes de interpretar los totales.

### Paso 11.4. Verificar casos observados de SE 27

Contar distritos y sumar la medida Gold que se construye con los tres grupos de edad de IRA. Incluir SE 26 como control histórico.

```sql
SELECT ano, semana_epidemiologica, count(*) AS filas,
       count(DISTINCT ubigeo) AS distritos,
       sum(ira_total_menores_5) AS casos_ira
FROM public.fact_vigilancia_clima
WHERE ano = 2024 AND semana_epidemiologica IN (26, 27)
GROUP BY ano, semana_epidemiologica ORDER BY semana_epidemiologica;
```

**Resultado esperado y criterio para continuar.** SE 27 debe dar 69 filas, 69 distritos y 1.788 casos sintéticos. SE 26 debe conservar los valores de la línea base.

### Paso 11.5. Consultar predicciones de SE 28

Consultar cada pronóstico y separar el conteo y el total por semana objetivo. Se incluye SE 27 en los totales como control del horizonte histórico. Esta tabla se verifica por semana porque carece de `run_id`.

```sql
SELECT ubigeo, ano, semana_epidemiologica, prediccion_casos
FROM public.predicciones_vigilancia
WHERE ano = 2024 AND semana_epidemiologica = 28
ORDER BY ubigeo;

SELECT ano, semana_epidemiologica, count(*) AS pronosticos,
       round(sum(prediccion_casos), 2) AS total_pronosticado
FROM public.predicciones_vigilancia
WHERE ano = 2024 AND semana_epidemiologica IN (27, 28)
GROUP BY ano, semana_epidemiologica ORDER BY semana_epidemiologica;
```

**Resultado esperado y criterio para continuar.** Pronósticos publicados para SE 28 y SE 27 histórica intacta. Registrar el conteo efectivo. Los 69 distritos de entrada son candidatos, y los rezagos incompletos pueden reducir ese número.

### Paso 11.6. Consultar métricas de Random Forest y persistencia

Unir por el `run_id` publicado. Este filtro excluye métricas de intentos que evaluaron el modelo pero no confirmaron Serving.

```sql
SELECT m.run_id, m.modelo, m.rmse, m.mae, m.r2,
       m.baseline_rmse, m.baseline_mae, m.baseline_r2
FROM public.metricas_evaluacion AS m
JOIN public.lotes AS l ON l.published_run_id = m.run_id
WHERE l.status = 'PUBLISHED'
  AND l.file_hash = 'c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669';
```

**Resultado esperado y criterio para continuar.** Evaluación vinculada a la publicación. Registrar los valores obtenidos. Las métricas son de la evaluación temporal del modelo, no una medición del error del pronóstico SE 28.

### Paso 11.7. Registrar conteos de las seis tablas

Registrar la línea base antes de la carga, repetir después de publicar y una vez más al validar la recuperación. Los conteos de hechos y predicciones incluyen sus semanas históricas.

```sql
SELECT 'dim_ubigeo' AS tabla, count(*) AS filas FROM public.dim_ubigeo
UNION ALL SELECT 'dim_tiempo', count(*) FROM public.dim_tiempo
UNION ALL SELECT 'fact_vigilancia_clima', count(*) FROM public.fact_vigilancia_clima
UNION ALL SELECT 'predicciones_vigilancia', count(*) FROM public.predicciones_vigilancia
UNION ALL SELECT 'lotes', count(*) FROM public.lotes
UNION ALL SELECT 'metricas_evaluacion', count(*) FROM public.metricas_evaluacion;
```

**Resultado esperado y criterio para continuar.** Las seis tablas son consultables. Contrastar diferencias con el corte y la corrida correctos. Los conteos agregados sirven como control adicional a la verificación por clave, semana y `run_id`.

## 12. Visualización de resultados en Power BI

**Objetivo.** Comparar los resultados importados con PostgreSQL. **Entorno.** Power BI Desktop con VPN activa.

1. Abrir una copia de trabajo del dashboard existente. En **Transformar datos → Administrar parámetros**, comprobar el DNS privado de PostgreSQL y `ira_evento_v1`. Usar el rol de lectura. Mantener las consultas de malaria en su origen independiente. [Guía de conexión](powerbi/README.md)
2. Esperar a que el step esté `COMPLETED` y el lote `PUBLISHED`. Pulsar **Inicio → Actualizar**. El modo Importar mantiene la última copia cargada hasta la actualización manual.
3. En Predicciones, seleccionar **2024 y semana objetivo 28**. Comprobar distritos, total pronosticado y visuales por distrito y provincia con las consultas de la sección 11. Verificar que la consulta de métricas corresponda al `run_id` de esta publicación. Si se revisan observaciones, filtrar Vigilancia por SE 27.
4. Identificar la vista como **escenario sintético, observación SE 27 → pronóstico SE 28**. Conservar por separado el **pronóstico histórico de SE 27**, generado desde observaciones reales de SE 26. Sin filtro semanal, una agregación puede sumar pronósticos de diferentes horizontes.

**Resultado esperado y criterio para continuar.** El dashboard actualizado muestra la semana objetivo correcta, y los indicadores filtrados coinciden con SQL. No guardar el escenario sintético sobre la copia histórica. [Modo Importar de Power BI](https://learn.microsoft.com/en-us/power-bi/connect-data/desktop-use-directquery)

## 13. Recuperación del estado histórico y apagado

### Paso 13.1. Conservar evidencia y congelar la entrada

**Objetivo.** Impedir nuevas publicaciones mientras se valida la recuperación. **Entorno.** Consola AWS, CloudShell y pgAdmin.

Guardar en almacenamiento privado: `VersionId`, `StepId`, `run_id`, extractos de logs sin secretos, conteos y copia del dashboard de prueba. Tomar un segundo backup Custom de la base posterior a la prueba. Mantener suspendidas las cargas reales, guardar la configuración de notificaciones y suspender temporalmente la regla IRA en una ventana autorizada. Verificar que no queden steps IRA pendientes o en ejecución con el comando del paso 13.4. Controlar reintentos de eventos antes de reabrir y, si se conserva el objeto de entrada, impedir que el rol EMR lea su versión mediante una denegación acotada de `s3:GetObjectVersion` a la clave sintética exacta. Es un cambio operativo sujeto a autorización.

**Resultado esperado y criterio para continuar.** Evidencia preservada, entrada congelada y trabajos de IRA concluidos. La recuperación descrita a continuación todavía no se ha probado en AWS. No reanudar ingestas reales hasta comprobarla.

### Paso 13.2. Restaurar PostgreSQL en una base separada

**Objetivo.** Validar la base histórica sin sobrescribir la base activa. **Entorno.** pgAdmin con el rol de respaldo y restauración autorizado.

En pgAdmin crear una base vacía, por ejemplo `ira_evento_v1_restaurada`. Seleccionarla, abrir **Restore…**, elegir el backup Custom anterior y mantener **Create database** y **Clean before restore** desactivados. Validar esquema, roles, permisos y secuencias. Repetir las consultas de la sección 11 en la copia y comparar con la línea base. Confirmar el lote histórico, los hechos SE 26 y los pronósticos SE 27. Si estaban ausentes antes de la prueba, comprobar que no existan el hash sintético, hechos SE 27, pronósticos SE 28 ni la evaluación del `run_id` de prueba.

Si se autoriza el retorno al servicio, V2 requiere el nombre literal `ira_evento_v1`. Cerrar conexiones a ambas bases, mantener detenida la entrada y conectarse a la base administrativa `postgres`. Con el rol autorizado, comprobar que el nombre de archivo esté libre y ejecutar cada sentencia por separado, verificando el resultado antes de la siguiente. La base con la prueba queda archivada.

```sql
ALTER DATABASE ira_evento_v1 RENAME TO ira_evento_v1_demo_archivada;
ALTER DATABASE ira_evento_v1_restaurada RENAME TO ira_evento_v1;
```

Si el segundo cambio falla tras completar el primero, y el nombre canónico sigue libre, revertir la conmutación con el siguiente comando. Mantener la pausa, porque esta reversión devuelve la base que contiene la prueba.

```sql
ALTER DATABASE ira_evento_v1_demo_archivada RENAME TO ira_evento_v1;
```

**Resultado esperado y criterio para continuar.** La base restaurada bajo el nombre canónico coincide con la línea base y los roles de lectura y ejecución funcionan. Conservar ambas copias. [Restauración Custom en pgAdmin](https://www.pgadmin.org/docs/pgadmin4/latest/restore_dialog.html)

### Paso 13.3. Verificar y preservar versiones en S3

**Objetivo.** Restablecer el uso de las referencias históricas y conservar los artefactos sintéticos con trazabilidad. **Entorno.** AWS CloudShell.

Exportar inventarios posteriores. Comparar por `Key`, `VersionId`, `IsLatest` y marcadores de borrado con los archivos del paso 8.2. Identificar por separado la entrada, Bronze por hash y control, resultados y artefactos por `run_id` de la prueba.

```bash
aws s3api list-object-versions --bucket sistema-predictivo-bigdata-lalibertad \
  --prefix ira-evento-v1/ --region us-east-1 --output json > ~/inventario_s3_despues_demo.json
aws s3api list-object-versions --bucket sistema-predictivo-bigdata-lalibertad \
  --prefix entrada/ira/IRA_2024_SE27_SINTETICO_DEMO.csv --region us-east-1 \
  --output json > ~/inventario_entrada_despues_demo.json
read -r -p 'Clave histórica registrada en el inventario previo: ' HISTORICAL_KEY
read -r -p 'VersionId histórico registrado: ' HISTORICAL_VERSION_ID
aws s3api head-object --bucket sistema-predictivo-bigdata-lalibertad \
  --key "$HISTORICAL_KEY" --version-id "$HISTORICAL_VERSION_ID" --region us-east-1
```

Si las versiones históricas vigentes siguen intactas, conservar las adiciones sintéticas en su espacio original como evidencia. El V2 toma el histórico semanal de lotes con estado `PUBLISHED` de la base restaurada, por lo que el Bronze sintético deja de participar. Si cambió una referencia histórica, mantener suspendida la ingesta. Seleccionar la versión exacta del inventario previo, copiarla primero a una ruta de revisión fuera de entrada y referencias activas y comprobar sus bytes o checksum. Solo con aprobación del operador, promover esa versión exacta a la clave operativa como una nueva versión y verificar sus bytes y vigencia. Conservar las otras versiones. Evitar borrados masivos o restauraciones del bucket completo.

**Resultado esperado y criterio para continuar.** Referencias históricas verificadas, artefactos sintéticos preservados, evento sintético bloqueado y base canónica validada. Rehabilitar las notificaciones y permitir cargas reales únicamente después de esos controles. Antes de la siguiente carga aprobada, verificar el corte temporal del clúster.

### Paso 13.4. Apagar los servicios y comprobar estados

**Objetivo.** Evitar costos ociosos tras confirmar el cierre y preservar los datos. **Entorno.** AWS CloudShell, consola AWS y AWS VPN Client.

Comprobar que no quedan trabajos pendientes ni activos. Solo si el clúster es dedicado y ya no se necesita, terminar el ID de esta sesión.

```bash
aws emr list-steps --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --step-states PENDING CANCEL_PENDING RUNNING --query 'Steps[].{Id:Id,Estado:Status.State}'
# Continuar únicamente si la lista está vacía:
aws emr terminate-clusters --cluster-ids "$CLUSTER_ID" --region us-east-1
aws emr wait cluster-terminated --cluster-id "$CLUSTER_ID" --region us-east-1
```

Con la recuperación y las verificaciones terminadas, y solo si la instancia admite detención y no tiene otros usuarios activos, detener RDS. El waiter y la consulta comprueban el estado. RDS puede reiniciarse automáticamente después de siete días. Almacenamiento y respaldos siguen generando cargos. [Detención temporal de RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/USER_StopInstance.html)

```bash
aws rds stop-db-instance --db-instance-identifier bigdata-postgres --region us-east-1
aws rds wait db-instance-stopped --db-instance-identifier bigdata-postgres --region us-east-1
aws rds describe-db-instances --db-instance-identifier bigdata-postgres --region us-east-1 \
  --query 'DBInstances[0].DBInstanceStatus' --output text
```

Cerrar las conexiones y desconectar AWS VPN Client. Solo si hay una asociación dedicada cuya retirada esté autorizada, registrar antes las rutas y usar el ID de asociación devuelto en el paso 6.2. Consultar luego el estado del endpoint y las asociaciones. Retirar una asociación borra sus rutas asociadas. [Desasociación de Client VPN](https://docs.aws.amazon.com/vpn/latest/clientvpn-admin/cvpn-working-target-disassociate.html)

```bash
read -r -p 'ID de la asociación VPN dedicada y autorizada: ' VPN_ASSOCIATION_ID
aws ec2 disassociate-client-vpn-target-network --client-vpn-endpoint-id "$VPN_ENDPOINT_ID" \
  --association-id "$VPN_ASSOCIATION_ID" --region us-east-1
aws ec2 describe-client-vpn-target-networks --client-vpn-endpoint-id "$VPN_ENDPOINT_ID" --region us-east-1
aws ec2 describe-client-vpn-endpoints --client-vpn-endpoint-ids "$VPN_ENDPOINT_ID" --region us-east-1 \
  --query 'ClientVpnEndpoints[0].Status.Code' --output text
```

**Resultado esperado y criterio de cierre.** EMR `TERMINATED`, RDS `stopped` si se detuvo, cliente VPN desconectado y asociación dedicada retirada si correspondía. El endpoint puede quedar `pending-associate` cuando se retira la última asociación. Conservar respaldos, inventarios y la evidencia de comprobación.

## 14. Solución de problemas

| Problema | Causa posible | Diagnóstico y acción |
|---|---|---|
| CSV ausente en CloudShell | Transferencia incompleta o ruta distinta | Usar `ls -lh "$HOME/IRA_2024_SE27_SINTETICO_DEMO.csv"` y repetir únicamente la transferencia a CloudShell si falta. |
| SHA-256 incorrecto | Copia equivocada, conversión de fin de línea o edición | Comparar con el manifiesto y recuperar los bytes aprobados. No cargar una copia alterada. |
| S3 devuelve 412 | Ya existe un objeto vigente en la clave | Consultar `list-object-versions` y `head-object`. Buscar el evento y el step existentes. Conservar la condición de escritura y la clave original. |
| Lambda no genera el trabajo | Filtro incorrecto, permiso, alias o clúster ausente o ambiguo | Revisar la configuración de la sección 7 y CloudWatch Logs. Confirmar el `VersionId`, el permiso de invocación desde S3 y un único clúster con nombre y etiqueta esperados. |
| EMR en `FAILED` | Bootstrap, archivo privado, límite temporal, S3, HDFS o conectividad | Consultar `describe-step`, `FailureDetails` y los logs del ID exacto. Comprobar el step administrativo, el venv, los permisos del driver y `master=yarn`. Evitar imprimir secretos. |
| Lote no publicado | Estado intermedio, hash ya publicado, discontinuidad o error en Serving | Consultar la auditoría por hash y `published_run_id`. Un step `COMPLETED` puede ser una omisión idempotente. Resolver la causa antes de decidir una recuperación controlada. |
| Power BI no muestra la semana | Importación anterior, conexión a otra base o filtros | Confirmar primero SQL y `PUBLISHED`, revisar el origen, actualizar manualmente y filtrar 2024 y semana objetivo 28. |
| Clúster terminado por inactividad | Alcanzó la política de seis horas | Clonar según el paso 6.4, identificar el ID nuevo y ejecutar la preparación que corresponda antes de una nueva carga autorizada. |
| Problemas con SSM o SSH | Nodo no administrado por SSM, IAM, ruta privada, VPN o identidad incorrecta | Comprobar instancia y estado de SSM con el comando inferior. Para SSH, comprobar la ruta aprobada, nombre efectivo, clave y grupo de seguridad desde la red autorizada. Evitar abrir puertos públicos o cambiar permisos a ciegas. |

```bash
read -r -p 'ID EC2 del nodo que se va a diagnosticar: ' EC2_INSTANCE_ID
aws ssm describe-instance-information --region us-east-1 \
  --filters "Key=InstanceIds,Values=$EC2_INSTANCE_ID" \
  --query 'InstanceInformationList[].{Id:InstanceId,Estado:PingStatus}'
```

La consulta verifica si SSM reconoce el nodo y si su agente está `Online`. Un resultado vacío requiere revisar registro, rol y conectividad. No es una prueba de conectividad SSH ni de acceso del bootstrap a Parameter Store.

## 15. Evidencias de ejecución en AWS

Las capturas documentan la ejecución exitosa de IRA V2 del 3 de diciembre de 2026 mediante **replay de Lambda**. Ese lote histórico parcial contiene **1.416 casos observados en 70 distritos** para 2024 SE 26 y produjo **69 pronósticos para SE 27**. EMR terminó en `COMPLETED` y PostgreSQL confirmó `PUBLISHED`. La carga directa sintética de este manual sigue pendiente de validación y sus resultados no forman parte de estas evidencias.

| Evaluación | Random Forest (RMSE / MAE / R²) | Persistencia (RMSE / MAE / R²) |
|---|---|---|
| Histórico del informe, corrección `33090e9` | 11,9084 / 6,8115 / 0,6378 | 13,5388 / 7,2547 / 0,5318 |
| Replay V2 del lote real parcial | 12,5593 / 7,2138 / 0,6168 | 14,1697 / 7,8341 / 0,5123 |

El corte histórico del informe reporta 1.604 casos en 74 distritos. La ejecución V2 excluyó nueve filas conflictivas y corresponde a una evaluación distinta. Los resultados sintéticos se obtendrán con las consultas de la sección 11.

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

---

## Demostración en vivo del pipeline automatizado IRA V2

Esta sesión está reservada para validar **S3 → Lambda → EMR → PostgreSQL → Power BI** a partir de una carga directa nueva. Las 12 evidencias anteriores corresponden al **replay** del lote histórico de SE 26 y su pronóstico para SE 27. En esta demostración el lote de entrada será **sintético**, para SE 27, y el pronóstico será para SE 28.

### 1. Requisitos previos

- Abrir AWS CloudShell en `us-east-1`, con permisos para consultar RDS, EMR, Lambda, CloudWatch Logs y S3, registrar steps, configurar la terminación automática y cargar el CSV autorizado.
- Confirmar que RDS `bigdata-postgres` esté `available`. Si está detenido, seguir [Reactivar para una sesión](#reactivar-para-una-sesión).
- Conectar Client VPN y abrir pgAdmin conectado a `ira_evento_v1`. Abrir el dashboard existente en Power BI con el pronóstico histórico de 2024 SE 27 preparado. Conservar una copia de visualización histórica antes de actualizar.
- Coordinar una ventana exclusiva. Pausar las cargas reales desde el respaldo hasta la recuperación. Si el entorno ya contiene hechos de 2024 SE 27 o un lote posterior al corte histórico previsto, resolver la discrepancia antes de preparar la demostración.

```bash
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
aws rds describe-db-instances --db-instance-identifier bigdata-postgres \
  --region us-east-1 --query 'DBInstances[0].DBInstanceStatus' --output text
```

### 2. Preparación del clúster EMR

En la consola de EMR, clonar el último clúster exitoso y desactivar la copia de steps anteriores. Conservar subred, grupos de seguridad, roles IAM, configuración de seguridad y argumentos del bootstrap de ese clúster. Confirmar esta configuración antes de crearlo:

| Campo | Valor |
|---|---|
| Nombre | `bigdata-lalibertad-emr-r6` |
| Release y aplicaciones | `emr-7.14.0`, Hadoop 3.4.2 y Spark 3.5.8 |
| Instancias | 1 nodo principal `m5.xlarge` y 1 nodo core `m5.xlarge` |
| Perfil de instancia | `BigDataIraEventoEMR` |
| Etiqueta | `Proyecto=BigDataLaLibertad` |
| Bootstrap | `s3://sistema-predictivo-bigdata-lalibertad/scripts/ira-evento-v1/bootstrap_ira_evento.sh` |
| Argumentos posicionales | `us-east-1`, DNS de RDS, usuario efectivo del driver y puerto conservado del clúster anterior |

El [bootstrap](scripts/ira-evento-v1/bootstrap_ira_evento.sh) configura el venv, obtiene el secreto privado y valida conectividad con PostgreSQL. [Clonación en EMR](https://docs.aws.amazon.com/emr/latest/ManagementGuide/clone-console.html) · [Versiones de EMR 7.14.0](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-7140-release.html)

En la misma terminal CloudShell, obtener el ID nuevo. La asignación solo es válida si hay un único clúster activo con el nombre esperado y está en `WAITING`. Si el comando falla, resolver el estado o la ambigüedad antes de continuar.

```bash
set -o pipefail
CLUSTER_ID="$(
  aws emr list-clusters --region us-east-1 \
    --cluster-states STARTING BOOTSTRAPPING RUNNING WAITING \
    --query "Clusters[?Name=='bigdata-lalibertad-emr-r6'].{id:Id,state:Status.State}" \
    --output json |
  jq -er 'if length == 1 and .[0].state == "WAITING" then .[0].id else error("Se requiere un único clúster activo en WAITING") end'
)"
: "${CLUSTER_ID:?Obtén el clúster en WAITING antes de continuar}"
aws emr describe-cluster --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query 'Cluster.{Name:Name,State:Status.State,Release:ReleaseLabel,Profile:Ec2InstanceAttributes.IamInstanceProfile,Tags:Tags}'
aws emr list-instance-groups --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query 'InstanceGroups[].{Role:InstanceGroupType,Type:InstanceType,Count:RequestedInstanceCount}'
aws emr list-bootstrap-actions --cluster-id "$CLUSTER_ID" --region us-east-1
```

### 3. Habilitar la semana epidemiológica 27

El bootstrap deja el límite en 26 y el driver V2 lee el archivo privado en el primario. Este step administrativo reproduce el procedimiento con `command-runner.jar`. Conserva los permisos del archivo porque escribe en el mismo archivo, deja intacto `IRA_EVENT_FIRST_WEEK` y muestra exclusivamente el límite. El comando se reconstruyó a partir del contrato del bootstrap y del driver. [Referencia de command-runner.jar](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-commandrunner.html)

```bash
: "${CLUSTER_ID:?Falta el ID nuevo}"
STEP_JSON="$(python3 - <<'PY'
import json

script = r"""
set -eu
sudo -n python3 - <<'CONFIG_PY'
from pathlib import Path
import os
import re

path = Path("/etc/sistema-predictivo/ira-evento-v1.env")
with path.open("r+b") as config:
    before = config.read()
    after, count = re.subn(
        rb"(?m)^IRA_EVENT_MAX_WEEK_2024=(?:'26'|'27'|26|27)(?=\r?$)",
        b"IRA_EVENT_MAX_WEEK_2024='27'",
        before,
    )
    if count != 1:
        raise SystemExit("No se encontró una única línea de límite válida.")
    if after != before:
        config.seek(0)
        config.write(after)
        config.truncate()
        config.flush()
        os.fsync(config.fileno())
print("IRA_EVENT_MAX_WEEK_2024=27")
CONFIG_PY
"""
print(json.dumps([{
    "Name": "CONFIGURACION-DEMO-SE27",
    "Type": "CUSTOM_JAR",
    "ActionOnFailure": "CONTINUE",
    "Jar": "command-runner.jar",
    "Args": ["bash", "-c", script],
}]))
PY
)"
CONFIG_STEP_ID="$(aws emr add-steps --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --steps "$STEP_JSON" --query 'StepIds[0]' --output text)"
aws emr wait step-complete --cluster-id "$CLUSTER_ID" --step-id "$CONFIG_STEP_ID" --region us-east-1
aws emr list-steps --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query "Steps[?Id=='$CONFIG_STEP_ID'].{Id:Id,Nombre:Name,Estado:Status.State}" --output table
```

Resultado esperado: `CONFIGURACION-DEMO-SE27` en `COMPLETED`. Este step prepara el entorno y no carga datos. Si falla, consultar su estado y sus logs antes de enviar el CSV. Evitar mostrar el contenido completo de `ira-evento-v1.env`.

### 4. Política de terminación automática

```bash
aws emr put-auto-termination-policy --cluster-id "$CLUSTER_ID" --auto-termination-policy IdleTimeout=21600 --region us-east-1
aws emr get-auto-termination-policy --cluster-id "$CLUSTER_ID" --region us-east-1
```

`21600` segundos equivalen a seis horas de inactividad. Mientras el clúster esté activo sigue generando costos. [Terminación automática de EMR](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-auto-termination-policy.html)

### 5. Verificar Lambda y S3 sin ejecutar la ingesta

```bash
aws lambda get-function-configuration --function-name bigdata-trigger-pipeline-ira \
  --region us-east-1 \
  --query '{State:State,Update:LastUpdateStatus,Handler:Handler,CodeSha256:CodeSha256,Bucket:Environment.Variables.S3_BUCKET,Input:Environment.Variables.IRA_INPUT_PREFIX,Cluster:Environment.Variables.EMR_CLUSTER_NAME,Project:Environment.Variables.EMR_PROJECT_TAG_VALUE,Prefix:Environment.Variables.EMR_SCRIPTS_PREFIX}'
aws s3api get-bucket-notification-configuration \
  --bucket sistema-predictivo-bigdata-lalibertad --region us-east-1 \
  --query 'LambdaFunctionConfigurations[].{Lambda:LambdaFunctionArn,Events:Events,Rules:Filter.Key.FilterRules}'
aws s3 ls s3://sistema-predictivo-bigdata-lalibertad/scripts/ira-evento-v2/ --region us-east-1
```

Confirmar Lambda activa y actualización exitosa, handler `lambda_function.lambda_handler`, y la notificación a esa función con evento `s3:ObjectCreated:*`, prefijo `entrada/ira/` y sufijo `.csv`. Si apunta a un alias, comprobar la versión de código de ese alias. El prefijo de scripts efectivo está fijado en [lambda_function.py](lambda_function.py) como `scripts/ira-evento-v2`. Un valor de entorno `Prefix` vacío por sí solo no impide el despacho V2. Si es necesario identificar el ZIP desplegado, comparar `CodeSha256` con `openssl dgst -sha256 -binary scripts/ira-evento-v2/lambda.zip | openssl base64 -A` desde la raíz del repositorio.

### 6. Respaldo previo a la demostración

1. En pgAdmin, clic derecho sobre `ira_evento_v1` → **Backup…** → formato **Custom**. Guardar `ira_evento_v1_antes_demo.backup` en almacenamiento privado, con esquema y datos completos. Confirmar proceso exitoso y archivo legible. Guardar también los conteos de la sección 10, el lote histórico con su `published_run_id` y los conteos por semana. Una restauración de prueba en una base vacía es la comprobación de que el respaldo sirve para recuperar. [Restauración Custom en pgAdmin](https://www.pgadmin.org/docs/pgadmin4/latest/restore_dialog.html)
2. Antes de cargar, verificar versionado `Enabled` y guardar ambos inventarios. El primero cubre la referencia, Bronze y salidas. El segundo comprueba por separado la clave de entrada, que está fuera de `ira-evento-v1/`.

```bash
aws s3api get-bucket-versioning --bucket sistema-predictivo-bigdata-lalibertad --region us-east-1 --query Status --output text
aws s3api list-object-versions --bucket sistema-predictivo-bigdata-lalibertad --prefix ira-evento-v1/ --region us-east-1 --output json > ~/inventario_s3_antes_demo.json
aws s3api list-object-versions \
  --bucket sistema-predictivo-bigdata-lalibertad \
  --prefix entrada/ira/IRA_2024_SE27_SINTETICO_DEMO.csv \
  --region us-east-1 --output json > ~/inventario_entrada_antes_demo.json
```

Registrar `Key`, `VersionId`, `IsLatest` y marcadores de borrado cuando existan. La clave exacta de entrada debe estar libre para esta primera carga. Guardar los inventarios con la evidencia privada.

> [!IMPORTANT]
> La corrida incorpora el lote sintético a la base compartida de IRA. Las corridas futuras reconstruyen el histórico con los lotes en `PUBLISHED`. S3 separa los artefactos por corrida, mientras PostgreSQL publica en las mismas tablas. Un respaldo sirve para recuperar y requiere verificación. Mantener pausadas las ingestas reales hasta completar el procedimiento de la sección 12.

### 7. Dataset sintético de demostración

Usar el archivo local `data/lotes_demo/presentacion/IRA_2024_SE27_SINTETICO_DEMO.csv` y conservar como documentación el `manifiesto_IRA_2024_SE27_SINTETICO_DEMO.json` de esa carpeta. El CSV usa los 14 encabezados del [contrato semanal](#contrato-del-csv-semanal-ira), UTF-8 sin BOM y punto y coma. Tiene **69 registros y 69 distritos**, **1.788 casos sintéticos de IRA en menores de cinco años**, y una sola semana, **2024 SE 27**.

El generador tomó los encabezados y datos geográficos del lote histórico SE 26, filtró distritos observados también en SE 25 y simuló los conteos con semilla `202427`, sin usar los conteos reales como entrada. Las defunciones sintéticas se fijaron en cero. El manifiesto registra cobertura climática local completa para SE 25–27 y la aceptación por el validador con límite 27.

En CloudShell, elegir **Actions → Upload file**, seleccionar el CSV local y confirmar que quede en `$HOME`. Transferirlo a CloudShell todavía no activa el bucket de ingesta. Mantener el manifiesto fuera de `entrada/ira/`. Comprobar los bytes antes de la carga:

```bash
printf '%s  %s\n' \
  c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669 \
  "$HOME/IRA_2024_SE27_SINTETICO_DEMO.csv" | sha256sum -c -
```

### 8. Comando principal de ingesta en vivo

Ejecutar este comando únicamente frente al docente, después de las verificaciones y el respaldo. La carga directa deberá producir la notificación de S3, la invocación de Lambda y un step de EMR. Guardar el `VersionId` devuelto. La condición protege la clave de una sobrescritura.

```bash
aws s3api put-object \
  --region us-east-1 \
  --bucket sistema-predictivo-bigdata-lalibertad \
  --key entrada/ira/IRA_2024_SE27_SINTETICO_DEMO.csv \
  --body "$HOME/IRA_2024_SE27_SINTETICO_DEMO.csv" \
  --content-type text/csv \
  --if-none-match '*'
```

### 9. Monitorización del evento y el procesamiento

```bash
aws logs tail /aws/lambda/bigdata-trigger-pipeline-ira --since 10m --region us-east-1
aws emr list-steps --cluster-id "$CLUSTER_ID" --region us-east-1 \
  --query 'Steps[].{Id:Id,Nombre:Name,Estado:Status.State}' --output table
read -r -p 'StepId del procesamiento indicado por Lambda: ' STEP_ID
aws emr describe-step --cluster-id "$CLUSTER_ID" --step-id "$STEP_ID" --region us-east-1 \
  --query 'Step.{Name:Name,Status:Status}' --output json
```

Correlacionar el `step` y `run` del log de Lambda con el step `ira-<run_id>`. `CONFIGURACION-DEMO-SE27` es el step administrativo. `PENDING` indica que espera recursos o turno, `RUNNING` que se está ejecutando, `COMPLETED` que EMR recibió una salida exitosa y `FAILED` que hay que consultar el motivo y los logs de ese step. La publicación se confirma aparte en PostgreSQL. Si falta el step, revisar la notificación, los permisos y los logs. Una invocación manual serviría para otro diagnóstico y no acredita esta prueba de ingesta automática.

### 10. Verificación en PostgreSQL

Ejecutar desde el Query Tool de pgAdmin conectado a `ira_evento_v1`. Estas consultas también sirven para registrar la línea base y verificar la recuperación. `published_run_id` se añade mediante la [migración de IRA](infra/ira_evento_postgres.sql).

```sql
SELECT file_name, file_hash AS sha256, batch_id, published_run_id AS run_id, status
FROM public.lotes
WHERE file_hash = 'c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669';

SELECT ano, semana_epidemiologica, count(*) AS filas_gold,
       count(DISTINCT ubigeo) AS distritos,
       sum(ira_total_menores_5) AS casos_ira_observados
FROM public.fact_vigilancia_clima
WHERE ano = 2024 AND semana_epidemiologica IN (26, 27)
GROUP BY ano, semana_epidemiologica ORDER BY semana_epidemiologica;

SELECT ano, semana_epidemiologica, count(*) AS pronosticos,
       round(sum(prediccion_casos), 2) AS total_pronosticado
FROM public.predicciones_vigilancia
WHERE ano = 2024 AND semana_epidemiologica IN (27, 28)
GROUP BY ano, semana_epidemiologica ORDER BY semana_epidemiologica;

SELECT m.run_id, m.modelo, m.rmse, m.mae, m.r2,
       m.baseline_rmse, m.baseline_mae, m.baseline_r2
FROM public.metricas_evaluacion AS m
JOIN public.lotes AS l ON l.published_run_id = m.run_id
WHERE l.status = 'PUBLISHED'
  AND l.file_hash = 'c05993d62d898dabaf0bca1fb9c1c4c368cd8bd9d03c4249bc57d2bb752fa669';

SELECT 'dim_ubigeo' AS tabla, count(*) AS filas FROM public.dim_ubigeo
UNION ALL SELECT 'dim_tiempo', count(*) FROM public.dim_tiempo
UNION ALL SELECT 'fact_vigilancia_clima', count(*) FROM public.fact_vigilancia_clima
UNION ALL SELECT 'predicciones_vigilancia', count(*) FROM public.predicciones_vigilancia
UNION ALL SELECT 'lotes', count(*) FROM public.lotes
UNION ALL SELECT 'metricas_evaluacion', count(*) FROM public.metricas_evaluacion;
```

Se espera exactamente un lote para el hash con `PUBLISHED` y el mismo `run_id` de Lambda. Para SE 27 deben aparecer 69 distritos y 1.788 casos sintéticos. Anotar el conteo efectivo de predicciones SE 28 y las métricas devueltas. Los 69 distritos del CSV son candidatos, no un conteo ya observado de pronósticos. La tabla de predicciones se verifica por semana objetivo porque carece de columna `run_id`.

### 11. Visualización en Power BI

Tras confirmar la publicación, pulsar **Actualizar** manualmente en la copia de trabajo del dashboard. Seleccionar **año 2024 y semana objetivo 28** en Predicciones. Rotular la vista como **escenario sintético, entrada SE 27 → pronóstico SE 28** y comparar el conteo con SQL. Si se muestra Vigilancia para SE 27, identificar sus observaciones como simuladas. Para métricas, verificar que el origen muestre el `published_run_id` de la demo. Mostrar por separado la captura histórica del pronóstico SE 27 generado desde el lote histórico SE 26.

### 12. Cierre y recuperación del estado histórico

1. **Cerrar la evidencia.** Guardar el `VersionId`, los IDs de clúster y step de esta sesión, el `run_id`, el estado `COMPLETED`, la fila `PUBLISHED`, las consultas y el dashboard filtrado. Inspeccionar los artefactos con el [monitoreo S3 de la sección 7](#comando-principal-de-ingesta-y-verificación). Si falla una etapa, conservar el mensaje y el estado del lote. Ante `PreconditionFailed`, identificar la versión y el step existentes. Evitar reintentos ciegos, sobrescrituras o renombrar el mismo CSV para volver a enviarlo.
2. **Congelar la entrada.** Mantener en pausa entregas reales y sintéticas. Guardar la configuración vigente de notificaciones y suspender temporalmente la regla IRA en una ventana autorizada. Esperar a que no queden steps de IRA en curso ni reintentos pendientes, y bloquear antes de reabrir la lectura por EMR de la clave sintética exacta mediante una denegación acotada de `s3:GetObjectVersion` en su rol. Así se conserva la versión para auditoría y un evento sintético tardío no vuelve a publicar. Registrar el cambio para el operador.
3. **PostgreSQL.** Conservar un segundo backup Custom de la base tras la demo. Restaurar el backup anterior en una base vacía, por ejemplo `ira_evento_v1_restaurada`, desde pgAdmin con **Create database** y **Clean before restore** desactivados. Comprobar esquemas, permisos del worker y del lector, secuencias, lote histórico, métricas y conteos contra la línea base. Verificar que el hash sintético, los hechos SE 27, los pronósticos SE 28 y la evaluación de la demo estén ausentes si estaban ausentes en esa línea base. La evaluación se registra antes de la transacción de Serving, así que revisar métricas y auditoría incluso tras un step fallido. El V2 espera el nombre literal `ira_evento_v1`. Si se autoriza el retorno al servicio, cerrar las conexiones a ambas bases, conectar a `postgres` como administrador y ejecutar estos cambios de nombre bajo la pausa de ingesta, comprobando cada resultado. Usar nombres libres y conservar la base de la demo:

   ```sql
   ALTER DATABASE ira_evento_v1 RENAME TO ira_evento_v1_demo_archivada;
   ALTER DATABASE ira_evento_v1_restaurada RENAME TO ira_evento_v1;
   ```

   Si se ejecutó el primer cambio y falla el segundo, con la entrada aún suspendida y el nombre canónico libre, revertir con `ALTER DATABASE ira_evento_v1_demo_archivada RENAME TO ira_evento_v1;`. Esa reversión devuelve la base con la demo y mantiene pendiente la recuperación histórica. Tras un cambio exitoso, reconectar pgAdmin y comprobar la línea base bajo el nombre canónico antes de refrescar Power BI.
4. **S3.** Repetir los dos inventarios de la sección 6 con nombres de salida `inventario_s3_despues_demo.json` e `inventario_entrada_despues_demo.json`. Comparar pares `Key`/`VersionId` y marcadores con los archivos previos. Deben permanecer las referencias y los artefactos históricos. Identificar las adiciones de la demo en la clave de entrada, Bronze por hash y los prefijos de corrida, control y métricas por `run_id`. Conservar estas versiones como evidencia y excluirlas de las referencias operativas. Al restaurar PostgreSQL, el Bronze sintético queda fuera de la lista de lotes `PUBLISHED` que usa V2 para reconstruir el histórico. Verificar las versiones históricas con `head-object` usando los valores registrados:

   ```bash
   aws s3api head-object --bucket sistema-predictivo-bigdata-lalibertad \
     --key "$HISTORICAL_KEY" --version-id "$HISTORICAL_VERSION_ID" --region us-east-1
   ```

   Si hubo una modificación histórica inesperada, mantener la pausa. Recuperar la versión registrada primero en una ruta de revisión fuera de la entrada y de las referencias activas, mediante una copia versionada autorizada. Comparar sus bytes o checksum con el esperado. Cualquier cambio de la versión visible de una referencia requiere aprobación y verificación independiente. Evitar borrados masivos, eliminación de versiones o restauración indiscriminada del bucket.
5. **Volver a operar o apagar.** Reanudar ingestas reales solo después de comprobar la base restaurada, las versiones históricas S3, la exclusión de la entrada sintética y la configuración de notificaciones. Volver a validar el corte autorizado para la siguiente carga real. Si termina la sesión, seguir [Apagado de servicios](#apagado-de-servicios) con el ID del clúster de hoy. Conservar los backups, inventarios y evidencias. La carga directa y la recuperación quedan pendientes de validar en el entorno de presentación.
