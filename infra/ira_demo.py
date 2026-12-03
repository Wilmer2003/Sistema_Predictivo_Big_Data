"""Demostración local de IRA con insumos sintéticos y publicación aislada."""
import argparse
import csv
import hashlib
import json
import math
import os
from pathlib import Path
from uuid import uuid4

CAMPOS = (
    "Departamento", "Provincia", "Distrito", "Ano", "Semana_Epidemiologica",
    "Codigo_Departamento", "Codigo_Ubigeo", "IRA_menores_2_meses",
    "IRA_2_a_11_meses", "IRA_1_a_4_anos", "Neumonia_menores_2_meses",
    "Neumonia_2_a_11_meses", "Neumonia_1_a_4_anos", "Defunciones",
)
NOMBRES = ("ira_sintetico_ensayo.csv", "ira_sintetico_presentacion.csv")


def generar(destino):
    destino.mkdir(parents=True, exist_ok=True)
    for revision, nombre in enumerate(NOMBRES):
        with (destino / nombre).open("x", encoding="utf-8", newline="") as salida:
            writer = csv.writer(salida, delimiter=";", lineterminator="\n")
            writer.writerow(CAMPOS)
            for indice, ubigeo in enumerate(("130101", "130301", "130306")):
                for ano in range(2021, 2025):
                    for semana in range(1, 17):
                        base = 5 + (semana * 3 + ano + indice * 7) % 18
                        ajuste = (3 + semana % 4) if revision else 0
                        writer.writerow((
                            "LA LIBERTAD", "DEMO_SINTETICA", f"DEMO_{ubigeo}", ano, semana,
                            13, ubigeo, base // 4, base // 2, base + ajuste,
                            semana % 2, 1, semana % 4, 0,
                        ))


def validar(ruta):
    with ruta.open(encoding="utf-8-sig", newline="") as entrada:
        reader = csv.DictReader(entrada, delimiter=";")
        if tuple(reader.fieldnames or ()) != CAMPOS:
            raise ValueError("Encabezado IRA incompatible.")
        claves = set()
        total = 0
        for fila in reader:
            ubigeo = fila["Codigo_Ubigeo"]
            ano, semana = int(fila["Ano"]), int(fila["Semana_Epidemiologica"])
            clave = (ubigeo, ano, semana)
            if (None in fila or clave in claves or len(ubigeo) != 6
                    or not ubigeo.isascii() or not ubigeo.isdigit() or not ubigeo.startswith("13")
                    or fila["Departamento"] != "LA LIBERTAD" or fila["Codigo_Departamento"] != "13"
                    or fila["Provincia"] != "DEMO_SINTETICA" or fila["Distrito"] != f"DEMO_{ubigeo}"
                    or not 2015 <= ano <= 2024 or not 1 <= semana <= (26 if ano == 2024 else 53)):
                raise ValueError("Se requiere un extracto sintético IRA elegible y con claves únicas.")
            medidas = [int(fila[c]) for c in CAMPOS[7:]]
            if any(not 0 <= v <= 1000000 for v in medidas):
                raise ValueError("Medidas IRA fuera de rango para la prueba.")
            claves.add(clave)
            total += sum(medidas[:3])
    if not claves:
        raise ValueError("CSV sin filas.")
    return claves, total


def upsert(cur, tabla, columnas, claves, filas):
    from psycopg2 import sql
    from psycopg2.extras import execute_values

    medidas = [c for c in columnas if c not in claves]
    formato = sql.SQL("""
        INSERT INTO public.{} AS vigente ({}) VALUES %s
        ON CONFLICT ({}) DO UPDATE SET {}
        WHERE ({}) IS DISTINCT FROM ({})
    """)
    ident = lambda nombres: sql.SQL(", ").join(map(sql.Identifier, nombres))
    consulta = formato.format(
        sql.Identifier(tabla), ident(columnas), ident(claves),
        sql.SQL(", ").join(sql.SQL("{} = excluded.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in medidas),
        sql.SQL(", ").join(sql.SQL("vigente.{}").format(sql.Identifier(c)) for c in medidas),
        sql.SQL(", ").join(sql.SQL("excluded.{}").format(sql.Identifier(c)) for c in medidas),
    )
    execute_values(cur, consulta, filas, page_size=len(filas) or 1)
    return max(cur.rowcount, 0)


def ejecutar(args):
    from datetime import datetime
    from importlib.resources import files
    from psycopg2.extras import Json
    from pyspark.sql import functions as F
    from src.common.config import AppConfig, PostgresConfig, SparkSettings
    from src.common.postgres import connect_postgres, postgres_cursor
    from src.common.spark_session import get_spark_session
    from src.ingestion.cargar_ira import cargar_ira
    from src.ingestion.batch_manager import BatchControlManager
    from src.integration.dimensional_model import construir_dim_tiempo, construir_dim_ubigeo, construir_fact_vigilancia
    from src.integration.integrar_datasets import aplicar_feature_engineering_completo, integrar_fuentes_silver
    from src.modeling.pipeline import DEFAULT_FEATURE_COLS, TARGET_COL_IRA, preparar_features_df
    from src.modeling.predict import generar_predicciones
    from src.modeling.train import entrenar_modelo_predictivo
    from src.preprocessing.limpiar_ira import procesar_silver_ira
    from src.preprocessing.limpiar_senamhi import procesar_silver_senamhi
    from src.serving.cargar_postgres import CLAVES_SERVING

    claves, total_esperado = validar(args.csv)
    with args.csv.open("rb") as entrada:
        huella = hashlib.file_digest(entrada, "sha256").hexdigest()

    class ConfigDemo(AppConfig):
        @property
        def root_dir(self):
            return Path(self.data_dir_override).parent

    workspace = args.workspace.resolve()
    pg = PostgresConfig(
        host="127.0.0.1", port=args.puerto, db="ira_demo", user="ira_demo",
        password=os.environ["IRA_DEMO_PASSWORD"], sslmode="disable", sslrootcert=None,
    )
    with postgres_cursor(connect_postgres(pg)) as cur:
        cur.execute("SELECT token FROM public.ira_demo_guard")
        if cur.fetchone() != (os.environ["IRA_DEMO_TOKEN"],):
            raise ValueError("La base no pertenece al entorno aislado de la demo.")
        cur.execute(files("src.serving").joinpath("schema.sql").read_text(encoding="utf-8"))
        cur.execute("SELECT batch_id FROM public.lotes WHERE file_hash=%s", (huella,))
        previo = cur.fetchone()
    if previo:
        print(f"Lote ya publicado: {previo[0]}. Estado visible conservado.")
        return

    run = f"demo-{huella[:12]}-{uuid4().hex[:8]}"
    root = workspace / "runs" / run
    cfg = ConfigDemo(
        env="local", data_dir_override=str(root / "data"), postgres=pg, run_id=run,
        spark=SparkSettings(master="local[2]", driver_memory="2g", shuffle_partitions=2, log_level="ERROR"),
    )
    lote = cargar_ira(str(args.csv), config=cfg)
    if lote is None or lote.file_hash != huella:
        raise ValueError("Bronze no coincide con el archivo validado.")

    spark = get_spark_session("IRA_DEMO_SINTETICA", config=cfg, extra_configs={
        "spark.jars.packages": "", "spark.ui.enabled": "false",
    })
    try:
        ira = procesar_silver_ira(spark=spark, input_path=lote.destination_path, config=cfg)
        if ira.count() != len(claves):
            raise ValueError("Silver modificó la cantidad esperada de filas.")
        clima = procesar_silver_senamhi(spark=spark, input_path=args.clima.resolve().as_posix(), config=cfg)
        integrado = integrar_fuentes_silver(ira, None, clima)
        if integrado.where("temp_media_promedio IS NULL OR precipitacion_total IS NULL OR dias_con_lluvia IS NULL").limit(1).count():
            raise ValueError("SENAMHI no cubre todas las semanas del CSV IRA.")
        features = aplicar_feature_engineering_completo(integrado).cache()
        dim_geo = construir_dim_ubigeo(ira)
        dim_tiempo = construir_dim_tiempo(features)
        fact = construir_fact_vigilancia(features)
        if features.count() != len(claves) or set(DEFAULT_FEATURE_COLS) - set(features.columns):
            raise ValueError("Gold no cumple el contrato de claves o características IRA.")
        gold = cfg.get_gold_path()
        tablas = {"dim_ubigeo": dim_geo, "dim_tiempo": dim_tiempo, "fact_vigilancia_clima": fact}
        for nombre, df in {**tablas, "features_ml": features}.items():
            destino = "fact_vigilancia" if nombre == "fact_vigilancia_clima" else nombre
            df.write.mode("errorifexists").parquet(f"{gold}/{destino}")
        BatchControlManager(cfg).mark_silver_batches_as_gold()

        validas = preparar_features_df(features)
        split = {r.periodo: r["count"] for r in validas.groupBy(
            F.when(F.col("ano") <= 2022, "train").otherwise("test").alias("periodo")
        ).count().collect()}
        if set(split) != {"train", "test"}:
            raise ValueError("El CSV necesita semanas entrenables en ambos lados del corte temporal.")
        modelo, reporte = entrenar_modelo_predictivo(features, config=cfg)
        preds = (generar_predicciones(modelo, validas.where("ano > 2022"))
                 .withColumn("tiempo_id", F.col("ano") * 100 + F.col("semana_epidemiologica")))
        preds.write.mode("errorifexists").parquet(cfg.get_predictions_path())
        tablas["predicciones_vigilancia"] = preds
        extraidas = {nombre: (df.columns, [tuple(r) for r in df.collect()]) for nombre, df in tablas.items()}
    finally:
        spark.stop()

    metricas = reporte["metricas_modelo"]
    baseline = reporte["metricas_baseline_persistencia"]
    ganancia = reporte["ganancia_vs_baseline"]
    if not all(math.isfinite(metricas[k]) and math.isfinite(baseline[k]) for k in ("rmse", "mae", "r2")):
        raise ValueError("Métricas no finitas.")
    cambios = {}
    with postgres_cursor(connect_postgres(pg)) as cur:
        cur.execute("LOCK TABLE public.ira_demo_guard IN EXCLUSIVE MODE")
        cur.execute("SELECT 1 FROM public.lotes WHERE file_hash=%s", (huella,))
        if cur.fetchone():
            print("Lote ya publicado por otra ejecución.")
            return
        cur.execute("SELECT ubigeo, ano, semana_epidemiologica FROM public.fact_vigilancia_clima")
        actuales = set(cur.fetchall())
        if actuales and actuales != claves:
            raise ValueError("Para una cobertura distinta, usa un Workspace nuevo.")
        for nombre, (columnas, filas) in extraidas.items():
            cambios[nombre] = upsert(cur, nombre, columnas, CLAVES_SERVING[nombre], filas)
        cur.execute("""
            INSERT INTO public.lotes
                (batch_id, source, file_name, file_hash, file_size_bytes, load_date,
                 ingest_timestamp, destination_path, status)
            VALUES (%s, 'ira', %s, %s, %s, %s, %s, %s, 'PROCESSED_GOLD')
        """, (lote.batch_id, lote.file_name, huella, lote.file_size_bytes, lote.load_date,
              lote.ingest_timestamp, lote.destination_path))
        cur.execute("""
            INSERT INTO public.metricas_evaluacion
            (run_id, timestamp_evaluacion, modelo, target, train_max_year, test_min_year,
             rmse, mae, r2, baseline_rmse, baseline_mae, baseline_r2,
             reduccion_rmse_porcentaje, reduccion_mae_porcentaje, supera_al_baseline,
             artifact_uri, reporte)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (run, datetime.fromisoformat(reporte["timestamp_evaluacion"]), "random_forest", TARGET_COL_IRA,
              2022, 2023, *(metricas[k] for k in ("rmse", "mae", "r2")),
              *(baseline[k] for k in ("rmse", "mae", "r2")),
              ganancia["reduccion_rmse_porcentaje"], ganancia["reduccion_mae_porcentaje"],
              ganancia["supera_al_baseline"], (root / "results/estadisticas/metricas_evaluacion.json").as_uri(),
              Json({**reporte, "run_id": run, "origen_demo": "sintetico"})))
        cur.execute("SELECT count(*), sum(ira_total_menores_5) FROM public.fact_vigilancia_clima")
        observado = tuple(cur.fetchone())
        cur.execute("SELECT count(*), sum(casos_reales) FROM public.predicciones_vigilancia")
        preds_observadas = tuple(cur.fetchone())
        preds_esperadas = (len(extraidas["predicciones_vigilancia"][1]), sum(
            fila[extraidas["predicciones_vigilancia"][0].index("casos_reales")]
            for fila in extraidas["predicciones_vigilancia"][1]
        ))
        if observado != (len(claves), total_esperado) or preds_observadas != preds_esperadas:
            raise ValueError("Serving no reprodujo los controles de Gold y predicciones.")

    resumen = dict(run=run, archivo=args.csv.name, sha256=huella, filas=observado[0],
                   total_ira=observado[1], predicciones=preds_observadas[0],
                   split=split, cambios=cambios, metricas=metricas)
    resumen_json = json.dumps(resumen, indent=2)
    (workspace / "ultimo_resumen.json").write_text(resumen_json, encoding="utf-8")
    print(resumen_json)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generar", type=Path)
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--clima", type=Path)
    parser.add_argument("--workspace", type=Path)
    parser.add_argument("--puerto", type=int)
    args = parser.parse_args()
    if args.generar:
        generar(args.generar)
    elif all((args.csv, args.clima, args.workspace, args.puerto)):
        ejecutar(args)
    else:
        parser.error("Indica --generar o --csv, --clima, --workspace y --puerto.")


if __name__ == "__main__":
    main()
