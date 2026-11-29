"""Silver, Gold y entrenamiento de IRA en memoria, sin winutils ni cambios al código del proyecto."""
import csv, ctypes, json, os, shutil, sys, time
from pathlib import Path

REPO = Path(sys.argv[1]).resolve()
TMP = Path(sys.argv[2]).resolve()
sys.path.insert(0, str(REPO))
os.environ.update(PIPELINE_ENV="local", PYSPARK_PYTHON=sys.executable, SPARK_LOCAL_IP="127.0.0.1")
# Prioridad por debajo de lo normal; la JVM de Spark la hereda.
k = ctypes.windll.kernel32
k.GetCurrentProcess.restype = ctypes.c_void_p
k.SetPriorityClass.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
assert k.SetPriorityClass(k.GetCurrentProcess(), 0x4000)

from pyspark.sql import SparkSession
from src.preprocessing.limpiar_ira import transformar_datos_ira
from src.preprocessing.limpiar_senamhi import transformar_datos_senamhi
from src.integration.integrar_datasets import integrar_fuentes_silver, aplicar_feature_engineering_completo
from src.modeling import pipeline as mp
from src.modeling.train import entrenar_modelo_predictivo
from src.modeling.predict import generar_predicciones

inicio = time.time()
spark = (SparkSession.builder.master("local[2]").appName("entrenamiento_ligero")
         .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "4")
         .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.ui.enabled", "false").config("spark.local.dir", str(TMP))
         .config("spark.sql.session.timeZone", "America/Lima")
         .config("spark.sql.constraintPropagation.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
try:
    def leer(fuente, sep):
        archivos = list((REPO / "data" / "raw" / fuente).glob("fecha_ingesta=*/*.csv"))
        assert len(archivos) == 1, archivos
        return spark.read.option("header", True).option("sep", sep).option("encoding", "UTF-8").csv(archivos[0].as_posix())

    raw_ira, raw_sen = leer("ira", ";"), leer("senamhi", ",")
    ira = transformar_datos_ira(raw_ira).cache()
    sen = transformar_datos_senamhi(raw_sen).cache()
    filas = {"ira_bronze": raw_ira.count(), "ira_silver": ira.count(),
             "senamhi_bronze": raw_sen.count(), "senamhi_silver": sen.count()}
    gold = aplicar_feature_engineering_completo(integrar_fuentes_silver(ira, None, sen)).cache()
    filas["gold"] = gold.count()
    filas["gold_sin_clima"] = gold.where("temp_media_promedio is null").count()
    filas["gold_claves_duplicadas"] = gold.groupBy("ubigeo", "ano", "semana_epidemiologica").count().where("count > 1").count()
    print("FILAS", json.dumps(filas))

    salida = REPO / "results" / "estadisticas"
    originales = list(mp.DEFAULT_FEATURE_COLS)
    fuga = ["ira_total_menores_5_media_movil_3s", "delta_ira_total_menores_5_1s"]
    resumen = {"filas": filas, "variables_excluidas": fuga}
    # La corrida sin fuga va al final: es la que queda en metricas_evaluacion.json.
    for nombre, columnas in (("codigo_actual_con_fuga", originales),
                             ("sin_fuga", [c for c in originales if c not in fuga])):
        mp.DEFAULT_FEATURE_COLS[:] = columnas
        print("\n######## CORRIDA:", nombre, "| variables:", len(columnas))
        t = time.time()
        modelo, reporte = entrenar_modelo_predictivo(gold, model_name=f"rf_ira_{nombre}")
        limpio = mp.preparar_features_df(gold)
        rf = modelo.stages[-1]
        reporte.update({
            "variables": columnas,
            "filas_entrenamiento": limpio.where("ano <= 2022").count(),
            "filas_prueba": limpio.where("ano > 2022").count(),
            "arboles": rf.getNumTrees, "profundidad_maxima": rf.getOrDefault("maxDepth"),
            "importancia_variables": dict(sorted(
                ((c, round(float(v), 4)) for c, v in zip(columnas, rf.featureImportances.toArray())),
                key=lambda x: -x[1])),
            "segundos": round(time.time() - t, 1),
        })
        (salida / f"metricas_{nombre}.json").write_text(json.dumps(reporte, indent=2), encoding="utf-8")
        resumen[nombre] = reporte
        if nombre == "sin_fuga":
            shutil.copy(salida / f"metricas_{nombre}.json", salida / "metricas_evaluacion.json")
            preds = generar_predicciones(modelo, limpio.where("ano > 2022")).orderBy("ubigeo", "ano", "semana_epidemiologica")
            with (salida / "predicciones_prueba_sin_fuga.csv").open("w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(preds.columns)
                w.writerows(preds.collect())
            (salida / "arboles_rf_ira_sin_fuga.txt").write_text(rf.toDebugString, encoding="utf-8")
    resumen["segundos_totales"] = round(time.time() - inicio, 1)
    (TMP / "resumen.json").write_text(json.dumps(resumen, indent=2), encoding="utf-8")
    print("RESUMEN", json.dumps(resumen))
finally:
    spark.stop()
