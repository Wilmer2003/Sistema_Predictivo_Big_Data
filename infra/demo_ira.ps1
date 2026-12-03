[CmdletBinding()]
param(
    [ValidateSet('Ensayo', 'Presentacion')][string]$Escenario = 'Ensayo',
    [string]$Csv,
    [string]$Clima,
    [string]$Workspace = (Join-Path ([IO.Path]::GetTempPath()) 'IRA-DEMO-SINTETICA'),
    [string]$PostgresBin = 'D:\PG18\bin',
    [string]$Python,
    [switch]$Detener
)

$ErrorActionPreference = 'Stop'
$Repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$Workspace = [IO.Path]::GetFullPath($Workspace)
if ($Workspace -eq $Repo -or $Workspace.StartsWith("$Repo\", [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Workspace debe estar fuera del repositorio.'
}

function Ejecutar {
    param([string]$Exe, [string[]]$Argumentos)
    & $Exe @Argumentos
    if ($LASTEXITCODE -ne 0) { throw "$Exe finalizó con código $LASTEXITCODE." }
}
$PgCtl = Join-Path $PostgresBin 'pg_ctl.exe'
$Cluster = Join-Path $Workspace 'postgres'
$Control = Join-Path $Workspace 'demo.json'
$Secreto = Join-Path $Workspace 'password.local'
if ($Detener) {
    if (!(Test-Path -LiteralPath $Control)) { throw 'Workspace de demo no encontrado.' }
    Ejecutar $PgCtl @('-D', $Cluster, '-m', 'fast', '-w', 'stop')
    return
}
if (!$Python) { $Python = Join-Path $Repo 'venv\Scripts\python.exe' }
if (!(Test-Path -LiteralPath $Python)) { throw 'Indica el ejecutable Python con -Python.' }
$Python = (Resolve-Path -LiteralPath $Python).Path
if (!$Csv) { $Csv = Join-Path $Repo "demo\fixtures\ira_sintetico_$($Escenario.ToLowerInvariant()).csv" }
if (!$Clima) { $Clima = Join-Path $Repo 'data\processed\senamhi\Clima_La_Libertad_2015_2024.csv' }
$Csv = (Resolve-Path -LiteralPath $Csv).Path
$Clima = (Resolve-Path -LiteralPath $Clima).Path

if (!(Test-Path -LiteralPath $Control)) {
    if (Test-Path -LiteralPath $Workspace) { throw 'Usa un Workspace nuevo o uno ya inicializado por este script.' }
    New-Item -ItemType Directory -Path $Workspace | Out-Null
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $listener.Start()
    try { $puerto = ([Net.IPEndPoint]$listener.LocalEndpoint).Port }
    finally { $listener.Stop() }
    $meta = @{ puerto = $puerto; token = [guid]::NewGuid().ToString('N') }
    [IO.File]::WriteAllText($Secreto, [guid]::NewGuid().ToString('N'))
    Ejecutar (Join-Path $PostgresBin 'initdb.exe') @(
        '-D', $Cluster, '-U', 'ira_demo', '--auth=scram-sha-256',
        "--pwfile=$Secreto", '-E', 'UTF8', '--no-locale'
    )
    $nuevo = $true
} else {
    $meta = Get-Content -LiteralPath $Control -Raw | ConvertFrom-Json
    $nuevo = $false
}

$Puerto = [string]$meta.puerto
& $PgCtl -D $Cluster status *> $null
if ($LASTEXITCODE -ne 0) {
    Ejecutar $PgCtl @('-D', $Cluster, '-l', (Join-Path $Workspace 'postgres.log'),
        '-o', "-h 127.0.0.1 -p $Puerto", '-w', 'start')
}
$env:IRA_DEMO_TOKEN = $meta.token
$env:IRA_DEMO_PASSWORD = [IO.File]::ReadAllText($Secreto)
$env:PGPASSWORD = $env:IRA_DEMO_PASSWORD
$env:PGSSLMODE = 'disable'
$env:PIPELINE_CONFIG_FILE = Join-Path $Workspace 'config-aislada.env'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYTHONDONTWRITEBYTECODE = '1'
if (Test-Path -LiteralPath (Join-Path $Repo 'hadoop\bin\winutils.exe')) {
    $env:HADOOP_HOME = Join-Path $Repo 'hadoop'
}
$psql = Join-Path $PostgresBin 'psql.exe'
$conexion = @('-X','-h','127.0.0.1','-p',$Puerto,'-U','ira_demo','-v','ON_ERROR_STOP=1')
Push-Location $Repo
try {
    if ($nuevo) {
        Ejecutar $psql ($conexion + @('-d', 'postgres', '-c', 'CREATE DATABASE ira_demo'))
        Ejecutar $psql ($conexion + @('-d', 'ira_demo', '-c',
            "CREATE TABLE public.ira_demo_guard (token text NOT NULL); INSERT INTO public.ira_demo_guard VALUES ('$($meta.token)')"))
        $meta | ConvertTo-Json | Set-Content -LiteralPath $Control -Encoding UTF8
    }

    Ejecutar $Python @('-B', '-m', 'infra.ira_demo', '--csv', $Csv, '--clima', $Clima,
        '--workspace', $Workspace, '--puerto', $Puerto)
    Ejecutar $psql ($conexion + @('-d', 'ira_demo', '-c',
        'SELECT count(*) AS filas, sum(ira_total_menores_5) AS registros_ira FROM public.fact_vigilancia_clima;
         SELECT count(*) AS predicciones FROM public.predicciones_vigilancia;
         SELECT count(*) AS lotes FROM public.lotes;
         SELECT run_id, rmse, mae, r2 FROM public.metricas_evaluacion ORDER BY timestamp_evaluacion DESC;'))
    Write-Output "Power BI: 127.0.0.1:$Puerto, base ira_demo, usuario ira_demo."
    Write-Output "Clave local de esta instancia: $Secreto"
    Write-Output "Resumen de controles: $Workspace\ultimo_resumen.json"
} finally {
    Pop-Location
    Remove-Item Env:IRA_DEMO_PASSWORD,Env:IRA_DEMO_TOKEN,Env:PGPASSWORD -ErrorAction SilentlyContinue
}
