"""STREAMING (Structured Streaming + foreachBatch).
Cada fichero que cae en stream_in/ -> micro-batch -> Bronze (tabla orders_stream, crudo y en modo append).
La limpieza NO se hace aquí: el Silver en Scala (run_silver.sh) lee Bronze histórico + Bronze streaming.

  python 07_streaming.py          # corre hasta Ctrl+C
  python 07_streaming.py 120      # se para solo a los 120 s"""
import sys
from config import *
from cleaning import RAW_ORDER_SCHEMA, with_audit

spark = get_spark("streaming")
timeout = int(sys.argv[1]) if len(sys.argv) > 1 else None

# 1) Origen. En producción solo cambia esta línea (Kafka / Event Hubs / Eventstream)
raw = with_audit(spark.readStream.schema(RAW_ORDER_SCHEMA).option("maxFilesPerTrigger", 5).json(STREAM_IN))

# 2) Qué se hace con cada micro-batch (un DataFrame normal y corriente)
def process_batch(batch_df, batch_id):
    n = batch_df.count()
    if n == 0:
        return
    write_table(batch_df, "bronze", "orders_stream", mode="append")
    print(f"[batch {batch_id}] recibidos={n}", flush=True)

query = (raw.writeStream.foreachBatch(process_batch)
         .option("checkpointLocation", f"{CHECKPOINTS}/orders_stream")     # recuerda qué ficheros ya procesó
         .trigger(processingTime="5 seconds").start())

if timeout:
    query.awaitTermination(timeout); query.stop()
    print("bronze_orders_stream:", read_table(spark, "bronze", "orders_stream").count(), "filas")
else:
    query.awaitTermination()
