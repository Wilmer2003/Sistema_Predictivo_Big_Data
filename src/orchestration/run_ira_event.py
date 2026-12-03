"""Run one versioned IRA input using isolated S3 and PostgreSQL destinations."""

import csv
from contextlib import ExitStack, closing
from dataclasses import replace
from datetime import date, timedelta
import hashlib
import os
from pathlib import Path
import re
from shutil import copyfileobj
from tempfile import TemporaryDirectory

from src.common.logger import get_logger
from src.common.postgres import connect_postgres
from src.common.s3_artifacts import validate_run_id
from src.ingestion.batch_manager import BatchControlManager, calculate_file_sha256

logger = get_logger(__name__)
ISOLATION = "ira-evento-v1"
DATABASE = "ira_evento_v1"
IRA_KEY = ("Codigo_Ubigeo", "Ano", "Semana_Epidemiologica")
IRA_HEADER = (
    "Departamento", "Provincia", "Distrito", "Ano", "Semana_Epidemiologica",
    "Codigo_Departamento", "Codigo_Ubigeo",
    "IRA_menores_2_meses", "IRA_2_a_11_meses", "IRA_1_a_4_anos",
    "Neumonia_menores_2_meses", "Neumonia_2_a_11_meses", "Neumonia_1_a_4_anos",
    "Defunciones",
)


def week_one(year):
    jan4 = date(year, 1, 4)
    return jan4 - timedelta(days=(jan4.weekday() + 1) % 7)


def week_start(year, week):
    start = week_one(year) + timedelta(weeks=week - 1)
    if week < 1 or start >= week_one(year + 1):
        raise ValueError(f"Semana epidemiológica inválida: {year}-{week:02}.")
    return start


def next_week(year, week):
    start = week_start(year, week) + timedelta(days=7)
    if start >= week_one(year + 1):
        return year + 1, 1
    return year, week + 1


def validate_csv(path, limit):
    weeks = set()
    districts = set()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream, delimiter=";", strict=True)
        if tuple(rows.fieldnames or ()) != IRA_HEADER:
            raise ValueError("El CSV IRA no tiene los encabezados originales en su orden esperado.")
        for row in rows:
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"Cantidad de columnas inválida en línea {rows.line_num}.")
            district = row["Codigo_Ubigeo"].strip()
            if (
                not re.fullmatch(r"13[0-9]{4}", district)
                or row["Codigo_Departamento"].strip() != "13"
                or row["Departamento"].strip().upper() != "LA LIBERTAD"
                or not all(re.fullmatch(r"[0-9]+", row[c].strip()) for c in IRA_HEADER[7:])
                or any(int(row[c]) > 2147483647 for c in IRA_HEADER[7:])
            ):
                raise ValueError(f"Código geográfico o conteo inválido en línea {rows.line_num}.")
            weeks.add((int(row["Ano"]), int(row["Semana_Epidemiologica"])))
            if district in districts:
                raise ValueError(f"UBIGEO duplicado en el lote semanal: {district}.")
            districts.add(district)
    if len(weeks) != 1:
        raise ValueError("El lote IRA debe contener exactamente una semana.")
    year, week = weeks.pop()
    week_start(year, week)
    if not 2015 <= year <= 2024 or (year == 2024 and week > limit):
        raise ValueError("La semana del CSV excede el corte de ingesta configurado.")
    return year, week


def build_gold(ira, climate, cutoff, target):
    from pyspark.sql import Window, functions as F
    from src.integration.dimensional_model import (
        construir_dim_tiempo, construir_dim_ubigeo, construir_fact_vigilancia,
    )
    from src.integration.integrar_datasets import agregar_ira_semanal, agregar_senamhi_semanal
    from src.modeling.pipeline import DEFAULT_FEATURE_COLS, TARGET_COL_IRA

    # Sunday-based CDC calendar. Use the input IRA week and reassign daily
    # SENAMHI dates before aggregation, including dates near year boundaries.
    start_of_week = F.date_sub(F.col("Fecha"), F.dayofweek("Fecha") - 1)
    climate = climate.filter(
        F.col("Estacion").isNotNull()
        & (F.col("Precipitacion_acumulada") >= 0)
        & (F.col("Temperatura_minima") <= F.col("Temperatura_maxima"))
        & F.col("tc").isNotNull()
    ).withColumn("_week", start_of_week)
    climate = climate.filter(F.col("_week") <= F.lit(week_start(*cutoff)))
    climate = climate.withColumn("Ano", F.year(F.date_add("_week", 3)))
    jan4 = F.make_date(F.col("Ano"), F.lit(1), F.lit(4))
    first_sunday = F.date_sub(jan4, F.dayofweek(jan4) - 1)
    climate = climate.withColumn(
        "Semana_Epidemiologica", (F.datediff("_week", first_sunday) / 7 + 1).cast("int"),
    )
    complete_weeks = climate.groupBy("Ano", "Semana_Epidemiologica").agg(
        F.countDistinct("Fecha").alias("_days"),
    ).filter("_days = 7").drop("_days")
    climate = agregar_senamhi_semanal(
        climate.join(complete_weeks, ["Ano", "Semana_Epidemiologica"], "inner")
    )

    observed = agregar_ira_semanal(ira).join(
        climate, ["ano", "semana_epidemiologica"], "left",
    )
    for name in ("malaria_casos_total", "malaria_b50", "malaria_b51"):
        observed = observed.withColumn(name, F.lit(None).cast("long"))

    last_rows = observed.filter(
        (F.col("ano") == cutoff[0]) & (F.col("semana_epidemiologica") == cutoff[1])
    )
    forecast = last_rows.select("ubigeo").withColumns({
        "ano": F.lit(target[0]),
        "semana_epidemiologica": F.lit(target[1]),
    })
    rows = observed.unionByName(forecast, allowMissingColumns=True)
    jan4 = F.make_date(F.col("ano"), F.lit(1), F.lit(4))
    rows = rows.withColumn("_week_start", F.date_add(
        F.date_sub(jan4, F.dayofweek(jan4) - 1),
        (7 * (F.col("semana_epidemiologica") - 1)).cast("int"),
    ))
    window = Window.partitionBy("ubigeo").orderBy("_week_start")
    lag_columns = {}
    for name in DEFAULT_FEATURE_COLS:
        source, length = name.rsplit("_lag", 1)
        lag = int(length)
        lag_columns[name] = F.when(
            F.datediff("_week_start", F.lag("_week_start", lag).over(window)) == lag * 7,
            F.lag(source, lag).over(window),
        )
    features = rows.withColumns(lag_columns).drop("_week_start")
    return (
        construir_dim_ubigeo(ira),
        construir_dim_tiempo(rows),
        construir_fact_vigilancia(observed),
        features.filter(F.col(TARGET_COL_IRA).isNotNull()),
        features.filter(F.col(TARGET_COL_IRA).isNull()).dropna(subset=DEFAULT_FEATURE_COLS),
    )


def read_ira_csv(spark, paths, limit):
    from src.preprocessing.limpiar_ira import transformar_datos_ira

    raw = spark.read.options(header=True, sep=";", encoding="UTF-8").csv(paths)
    return transformar_datos_ira(raw, ultima_semana_2024=limit)


def run_spark(config, conn, audit, file_hash, current, previous, cutoff, first_week, limit):
    from pyspark.sql import functions as F
    from src.common.emr_artifacts import EmrRunArtifacts
    from src.common.spark_session import get_spark_session, stop_spark_session
    from src.modeling.predict import generar_predicciones
    from src.modeling.train import entrenar_modelo_predictivo
    from src.serving.cargar_postgres import insertar_filas_serving
    from src.serving.metricas import persistir_metricas_aws

    reference = f"s3://{config.s3_bucket}/{ISOLATION}/referencia"
    spark = get_spark_session(
        app_name="IRA_Semanal_Aislado", config=config,
        extra_configs={
            "spark.master": "yarn",
            "spark.sql.sources.commitProtocolClass":
                "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol",
            "spark.sql.parquet.output.committer.class":
                "org.apache.parquet.hadoop.ParquetOutputCommitter",
            "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "1",
            "spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs": "true",
            "spark.sql.files.ignoreMissingFiles": "false",
            "spark.sql.files.ignoreCorruptFiles": "false",
        },
    )
    with ExitStack() as resources:
        resources.callback(stop_spark_session, spark)
        context = spark.sparkContext
        deploy_mode = context.getConf().get("spark.submit.deployMode", "")
        logger.info("Spark master=%s deployMode=%s applicationId=%s",
                    context.master, deploy_mode, context.applicationId)
        if context.master != "yarn" or deploy_mode != "client" or not context.applicationId.startswith("application_"):
            raise RuntimeError("IRA requiere una aplicación YARN iniciada con spark-submit en modo client.")
        artifacts = resources.enter_context(EmrRunArtifacts(spark, config))
        s3_path = artifacts.path(reference)
        s3_fs = s3_path.getFileSystem(artifacts.hadoop_conf)
        logger.info("Conector S3 de lectura=%s; protocolo de commit HDFS=%s; committer Parquet=%s",
                    s3_fs.getClass().getName(),
                    spark.conf.get("spark.sql.sources.commitProtocolClass"),
                    spark.conf.get("spark.sql.parquet.output.committer.class"))
        year, week = first_week
        history = spark.read.parquet(f"{reference}/ira")
        history = history.filter(
            (F.col("Ano") < year) | ((F.col("Ano") == year) & (F.col("Semana_Epidemiologica") < week))
        )
        if previous:
            history = history.unionByName(read_ira_csv(spark, previous, limit))
        if history.groupBy(*IRA_KEY).count().filter("count > 1").take(1):
            raise ValueError("El histórico IRA contiene claves duplicadas.")
        latest = history.agg(F.max(F.struct("Ano", "Semana_Epidemiologica"))).first()[0]
        if latest is None or next_week(*latest) != cutoff:
            raise ValueError("El lote debe seguir inmediatamente al último corte histórico publicado.")

        incoming = read_ira_csv(spark, [current], limit)
        expected = incoming.count()
        if expected == 0 or incoming.filter(
            (F.col("Ano") != cutoff[0]) | (F.col("Semana_Epidemiologica") != cutoff[1])
        ).take(1):
            raise RuntimeError("Bronze IRA no produjo filas Silver para el corte validado.")
        ira = history.unionByName(incoming)
        silver_path = f"{config.get_silver_path('ira')}/parquet"
        ira = artifacts.parquet(ira, silver_path)
        if ira.filter(
            (F.col("Ano") == cutoff[0]) & (F.col("Semana_Epidemiologica") == cutoff[1])
        ).count() != expected:
            raise RuntimeError("Cambió la cantidad de distritos del lote semanal en Silver.")
        update_stage(conn, file_hash, "PROCESSED_SILVER")
        audit.publish_snapshot("silver", file_hash=file_hash)

        climate = spark.read.parquet(f"{reference}/senamhi")
        dim_ubigeo, dim_tiempo, fact, history_features, forecast = build_gold(
            ira, climate, cutoff, next_week(*cutoff),
        )
        forecast_count = forecast.count()
        if not forecast_count:
            raise ValueError("Ningún distrito tiene tres semanas consecutivas con predictores completos.")
        logger.info("Corte=%s, semana objetivo=%s, distritos elegibles=%d",
                    cutoff, next_week(*cutoff), forecast_count)

        gold_path = config.get_gold_path()
        dim_ubigeo = artifacts.parquet(dim_ubigeo, f"{gold_path}/dim_ubigeo")
        dim_tiempo = artifacts.parquet(dim_tiempo, f"{gold_path}/dim_tiempo")
        fact = artifacts.parquet(fact, f"{gold_path}/fact_vigilancia")
        history_features = artifacts.parquet(history_features, f"{gold_path}/features_ml")
        update_stage(conn, file_hash, "PROCESSED_GOLD")
        audit.publish_snapshot("gold", file_hash=file_hash)

        model, report = entrenar_modelo_predictivo(history_features, config=config, persistir=False)
        model = artifacts.model(model, config.get_model_path())
        preds = generar_predicciones(model, forecast, target_col=None)
        preds = artifacts.parquet(preds, config.get_predictions_path()).join(
            dim_tiempo.select("ano", "semana_epidemiologica", "tiempo_id"),
            ["ano", "semana_epidemiologica"],
        )
        if preds.count() != forecast_count:
            raise RuntimeError("Serving perdió o multiplicó filas del pronóstico.")

        persistir_metricas_aws(config, report)
        with conn, conn.cursor() as cur:
            for table, frame in (
                ("dim_ubigeo", dim_ubigeo), ("dim_tiempo", dim_tiempo),
                ("fact_vigilancia_clima", fact), ("predicciones_vigilancia", preds),
            ):
                insertar_filas_serving(cur, frame, config.postgres.schema, table)
            cur.execute(
                "UPDATE public.lotes SET status = 'PUBLISHED', published_run_id = %s, "
                "updated_at = CURRENT_TIMESTAMP "
                "WHERE source = 'ira' AND file_hash = %s AND status = 'PROCESSED_GOLD'",
                (config.run_id, file_hash),
            )
            if cur.rowcount != 1:
                raise RuntimeError("No se pudo confirmar el lote junto con Serving.")


def update_stage(conn, file_hash, status):
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE public.lotes SET status = %s, updated_at = CURRENT_TIMESTAMP "
            "WHERE source = 'ira' AND file_hash = %s AND status <> 'PUBLISHED'",
            (status, file_hash),
        )
        if cur.rowcount != 1:
            raise RuntimeError("El lote IRA no está registrado para esta corrida.")


def run_ira_event(config, key, version_id):
    import boto3
    from src.ingestion.cargar_ira import cargar_ira

    if (
        not config.is_aws or not config.s3_bucket or config.postgres.db != DATABASE
        or config.postgres.schema != "public"
    ):
        raise ValueError(f"El modo IRA S3 requiere AWS y la base aislada {DATABASE}, esquema public.")
    if not re.fullmatch(r"entrada/ira/[A-Za-z0-9][A-Za-z0-9_. -]*\.csv", key, re.IGNORECASE):
        raise ValueError("La entrada debe ser un CSV directamente en entrada/ira/.")
    if not key.startswith("entrada/ira/") or not version_id or version_id == "null":
        raise ValueError("El CSV necesita una versión explícita de S3.")
    if not os.environ.get("PIPELINE_RUN_ID"):
        raise ValueError("El step debe definir PIPELINE_RUN_ID.")
    if config.spark.master != "yarn":
        raise ValueError("El step debe exportar SPARK_MASTER=yarn para el driver.")
    validate_run_id(config.run_id)
    config = replace(config, aws_prefix=ISOLATION, isolate_run=True)
    limit = int(os.getenv("IRA_EVENT_MAX_WEEK_2024", "26"))
    if limit not in (26, 27):
        raise ValueError("El límite autorizado de 2024 debe ser SE 26 o SE 27.")
    first_week = tuple(map(int, os.getenv("IRA_EVENT_FIRST_WEEK", "2024-26").split("-")))
    if first_week not in ((2024, 26), (2024, 27)) or first_week[1] > limit:
        raise ValueError("La primera semana debe ser 2024-26 o 2024-27 dentro del corte autorizado.")

    s3 = boto3.client("s3", region_name=config.aws_region)
    audit = BatchControlManager(config=config)
    with TemporaryDirectory() as temp, closing(connect_postgres(config.postgres)) as conn:
        path = Path(temp) / key.rsplit("/", 1)[-1]
        response = s3.get_object(Bucket=config.s3_bucket, Key=key, VersionId=version_id)
        with closing(response["Body"]) as body, path.open("wb") as output:
            copyfileobj(body, output)
        cutoff = validate_csv(path, limit)
        if cutoff < first_week:
            raise ValueError("El lote antecede a la primera semana fijada para este entorno.")
        file_hash = calculate_file_sha256(str(path))

        # Session lock survives commits and protects the baseline of concurrent steps.
        with conn, conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(hashtext(%s)::bigint)", (ISOLATION,))
            cur.execute(
                "SELECT source, status, destination_path FROM public.lotes WHERE file_hash = %s",
                (file_hash,),
            )
            existing = cur.fetchone()
            if existing and existing[0] != "ira":
                raise ValueError("El hash pertenece a otra fuente.")
            if existing and existing[1] == "PUBLISHED":
                logger.info("Lote IRA %s ya publicado.", file_hash)
                return
            cur.execute(
                "SELECT destination_path FROM public.lotes "
                "WHERE source = 'ira' AND status = 'PUBLISHED' ORDER BY batch_id",
            )
            previous = [row[0] for row in cur.fetchall()]

        current = f"{config.get_bronze_path('ira')}/sha256={file_hash}/lote.csv"
        if existing and existing[2] != current:
            raise ValueError("La ruta del lote registrado está fuera del Bronze aislado esperado.")
        if any(not uri.startswith(f"{config.get_bronze_path('ira')}/sha256=") for uri in previous):
            raise ValueError("El registro contiene lotes publicados fuera del Bronze aislado.")
        if existing is None or existing[1] == "FAILED":
            metadata = cargar_ira(str(path), config=config)
            if metadata is None or metadata.destination_path != current:
                raise RuntimeError("No se pudo registrar el lote IRA en Bronze.")
        bronze = s3.get_object(Bucket=config.s3_bucket, Key=current.split("/", 3)[3])
        digest = hashlib.sha256()
        with closing(bronze["Body"]) as body:
            for chunk in body.iter_chunks(chunk_size=1024 * 1024):
                digest.update(chunk)
        if digest.hexdigest() != file_hash:
            raise RuntimeError("El contenido Bronze difiere de la versión de entrada registrada.")
        audit.publish_snapshot("bronze", file_hash=file_hash)
        run_spark(config, conn, audit, file_hash, current, previous, cutoff, first_week, limit)
        logger.info("Lote PUBLISHED hash=%s run_id=%s", file_hash, config.run_id)
