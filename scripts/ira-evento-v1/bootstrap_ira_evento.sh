#!/usr/bin/env bash
set +x
set -euo pipefail
umask 077
export AWS_PAGER="" AWS_CLI_AUTO_PROMPT=off

fail() {
    printf 'Bootstrap IRA: %s\n' "$1" >&2
    exit 1
}

if [[ $# -lt 3 || $# -gt 4 ]]; then
    fail "Uso: bootstrap_ira_evento.sh REGION ENDPOINT_RDS USUARIO_DRIVER_YARN [PUERTO]"
fi
if (( EUID != 0 )); then
    exec sudo -n -- /bin/bash "$0" "$@"
fi

region=$1
host=$2
driver_user=$3
port=${4:-5432}
[[ $region =~ ^[a-z]{2}-[a-z]+-[0-9]+$ ]] || fail "Región AWS inválida."
[[ $host =~ ^[a-z0-9][a-z0-9.-]+\.rds\.amazonaws\.com$ ]] || fail "Usa el endpoint DNS nativo de RDS."
[[ $port =~ ^[1-9][0-9]{0,4}$ ]] && (( port <= 65535 )) || fail "Puerto PostgreSQL inválido."
[[ $driver_user =~ ^[a-z_][a-z0-9_-]*$ ]] || fail "Usuario efectivo de YARN inválido."
driver_uid=$(id -u "$driver_user" 2>/dev/null) || fail "El usuario efectivo de YARN no existe en el nodo."
(( driver_uid != 0 )) || fail "El driver debe usar una cuenta sin privilegios de root."

for command in aws curl openssl python3 runuser sed install mktemp; do
    command -v "$command" >/dev/null || fail "Falta $command."
done
if ! command -v setfacl >/dev/null; then
    if command -v dnf >/dev/null; then
        dnf -y install acl
    elif command -v yum >/dev/null; then
        yum -y install acl
    else
        fail "Hace falta setfacl para restringir la lectura al usuario efectivo del driver."
    fi
fi

artifacts=s3://sistema-predictivo-bigdata-lalibertad/scripts/ira-evento-v1
venv=/opt/sistema-predictivo/ira-evento-v1/venv
config_dir=/etc/sistema-predictivo
config_file=$config_dir/ira-evento-v1.env
ca_file=$config_dir/rds-global-bundle.pem
workdir=$(mktemp -d)
config_temp=""
trap 'if [[ -n $config_temp ]]; then rm -f -- "$config_temp"; fi; rm -rf -- "$workdir"' EXIT

aws s3 cp "$artifacts/requirements.txt" "$workdir/requirements.txt" --region "$region" --only-show-errors
aws s3 cp "$artifacts/install_emr_dependencies.sh" "$workdir/install.sh" --region "$region" --only-show-errors
test -s "$workdir/requirements.txt" && test -s "$workdir/install.sh" || fail "Artefactos de instalación vacíos."
sed -i 's/\r$//' "$workdir/install.sh" "$workdir/requirements.txt"
install -d -m 0755 /opt/sistema-predictivo/ira-evento-v1
# Create the shared Python environment with read/execute access for YARN.
(
    umask 022
    EMR_PYTHON="$(command -v python3)" bash "$workdir/install.sh" "$workdir/requirements.txt" "$venv"
)

curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --tlsv1.2 --retry 3 --connect-timeout 10 --max-time 60 \
    https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem --output "$workdir/rds.pem"
openssl crl2pkcs7 -nocrl -certfile "$workdir/rds.pem" -out /dev/null || fail "CA de RDS inválida."

if [[ ! -d $config_dir ]]; then
    install -d -m 0755 "$config_dir"
fi
install -o root -g root -m 0644 "$workdir/rds.pem" "$ca_file"
config_temp=$(mktemp "$config_dir/.ira-evento-v1.env.XXXXXXXX")
"$venv/bin/python" - "$region" "$host" "$port" "$ca_file" "$config_temp" <<'PY'
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys

from dotenv import dotenv_values

region, host, port, ca, target = sys.argv[1:]
parameter_name = "/bigdata/ira-evento-v1/postgres-password"
try:
    request = subprocess.run(
        ["aws", "ssm", "get-parameter", "--region", region, "--name", parameter_name,
         "--with-decryption", "--query", "Parameter", "--output", "json"],
        capture_output=True, text=True, timeout=45,
    )
except (OSError, subprocess.TimeoutExpired):
    sys.exit("La consulta a SSM no se pudo completar.")
if request.returncode:
    sys.exit("No se pudo leer el SecureString. Comprueba IAM, KMS y acceso a SSM.")
try:
    parameter = json.loads(request.stdout)
except ValueError:
    sys.exit("SSM devolvió una respuesta inválida.")
password = parameter.get("Value")
if parameter.get("Type") != "SecureString" or not isinstance(password, str) or not password:
    sys.exit("El parámetro debe ser un SecureString no vacío.")
if any(char in password for char in ("\r", "\n", "\0")) or "${" in password:
    sys.exit("La contraseña no se puede representar con el lector dotenv del pipeline.")

values = {
    "POSTGRES_HOST": host,
    "POSTGRES_PORT": port,
    "POSTGRES_DB": "ira_evento_v1",
    "POSTGRES_USER": "ira_evento_worker",
    "POSTGRES_PASSWORD": password,
    "POSTGRES_SCHEMA": "public",
    "POSTGRES_SSLMODE": "verify-full",
    "POSTGRES_SSLROOTCERT": ca,
    "IRA_EVENT_FIRST_WEEK": "2024-26",
    "IRA_EVENT_MAX_WEEK_2024": "26",
}

def quote(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

content = "".join(f"{key}={quote(value)}\n" for key, value in values.items())
if dotenv_values(stream=StringIO(content)) != values:
    sys.exit("La configuración no pasó la validación de lectura.")
Path(target).write_text(content, encoding="utf-8")
PY

# Keep root as the owner. Only this OS account receives a read ACL.
setfacl -b "$config_temp"
setfacl -m "u:$driver_user:r--" "$config_temp"
runuser -u "$driver_user" -- test -x "$venv/bin/python" || fail "YARN no puede ejecutar Python."
runuser -u "$driver_user" -- test -r "$config_temp" || fail "YARN no puede leer la configuración."
runuser -u "$driver_user" -- test -r "$ca_file" || fail "YARN no puede leer la CA de RDS."
runuser -u "$driver_user" -- "$venv/bin/python" - "$config_temp" <<'PY'
import sys
import boto3
import pandas
import pyarrow
import psycopg2
from dotenv import dotenv_values

cfg = dotenv_values(sys.argv[1])
try:
    conn = psycopg2.connect(
        host=cfg["POSTGRES_HOST"], port=cfg["POSTGRES_PORT"],
        dbname=cfg["POSTGRES_DB"], user=cfg["POSTGRES_USER"],
        password=cfg["POSTGRES_PASSWORD"], sslmode=cfg["POSTGRES_SSLMODE"],
        sslrootcert=cfg["POSTGRES_SSLROOTCERT"], connect_timeout=10,
    )
    conn.close()
except psycopg2.Error:
    sys.exit("El usuario del driver no pudo conectar a RDS con verify-full. Comprueba DNS, red, CA y credenciales.")
PY
mv -fT -- "$config_temp" "$config_file"
config_temp=""
printf 'Bootstrap IRA listo. Python=%s, configuración=%s, usuario YARN=%s\n' \
    "$venv/bin/python" "$config_file" "$driver_user"
