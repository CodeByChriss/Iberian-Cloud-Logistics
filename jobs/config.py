"""Configuración común. Local (Docker) y Fabric usan el mismo código; solo cambian estas variables."""
import os
from pyspark.sql import SparkSession

BASE_PATH = os.getenv("BASE_PATH", "/data")
TABLE_FORMAT = os.getenv("TABLE_FORMAT", "delta")      # "delta" o "parquet"
SPARK_MASTER = os.getenv("SPARK_MASTER", "")           # ej. spark://spark-master:7077 (vacío = local[2])

LANDING = f"{BASE_PATH}/landing"         # ficheros históricos (batch)
STREAM_IN = f"{BASE_PATH}/stream_in"     # buzón donde llegan los eventos en tiempo real
REPLAY = f"{BASE_PATH}/replay"           # dataset apartado para simular streaming (solo pruebas)
LAKE = f"{BASE_PATH}/lakehouse"
CHECKPOINTS = f"{BASE_PATH}/checkpoints"
# Rutas para Python "normal" (open, os). En Fabric son /lakehouse/default/Files/...
LOCAL_LANDING, LOCAL_STREAM_IN, LOCAL_REPLAY = LANDING, STREAM_IN, REPLAY
LOCAL_EXPORT = f"{BASE_PATH}/export_bi"   # CSV de los data marts para subir a Power BI web

def path(layer, name):
    return f"{LAKE}/{layer}/{name}"

def get_spark(app_name):
    b = SparkSession.builder.appName(app_name)
    if SPARK_MASTER:
        b = (b.master(SPARK_MASTER)
             .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "localhost"))
             .config("spark.driver.bindAddress", "0.0.0.0"))
    else:
        b = b.master("local[2]")
    if TABLE_FORMAT == "delta":
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
              .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
        if not os.getenv("DELTA_JARS_PRESENT"):          # en Docker las jars ya vienen en la imagen
            from delta import configure_spark_with_delta_pip
            b = configure_spark_with_delta_pip(b)
    spark = (b.config("spark.sql.shuffle.partitions", "4")                 # datos pequeños: 4 en vez de 200
              .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")    # fechas mal formateadas -> null (no error)
              .config("spark.sql.ansi.enabled", "false")                   # cast inválido -> null (no error)
              .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark

def write_table(df, layer, name, mode="overwrite"):
    df.write.format(TABLE_FORMAT).mode(mode).save(path(layer, name))

def read_table(spark, layer, name):
    return spark.read.format(TABLE_FORMAT).load(path(layer, name))

def table_exists(spark, layer, name):
    try:
        read_table(spark, layer, name); return True
    except Exception:
        return False

def export_csv(df, name):
    """Guarda un DataFrame pequeño (un data mart) como UN solo CSV listo para subir a Power BI web.
    UTF-8 con BOM (utf-8-sig) para que las tildes se vean bien; decimales con punto; nulos = vacío."""
    import csv, os
    os.makedirs(LOCAL_EXPORT, exist_ok=True)
    rows = df.collect()                      # los marts son pequeños (miles de filas), cabe en el driver
    file = f"{LOCAL_EXPORT}/{name}.csv"
    with open(file, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in rows:
            w.writerow(["" if v is None else v for v in r])
    print(f"CSV exportado: {file} ({len(rows)} filas)")
