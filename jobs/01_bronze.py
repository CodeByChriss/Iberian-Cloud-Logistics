"""BRONZE: guardar lo que llega TAL CUAL (todo texto) + auditoría. No se limpia ni se rechaza nada."""
from pyspark.sql import functions as F
from config import *
from cleaning import RAW_CUSTOMER_SCHEMA, RAW_ORDER_SCHEMA, with_audit

spark = get_spark("bronze")

def ingest(pattern, schema, table):
    # con un esquema todo-texto, una línea de JSON rota se lee como una fila con TODO a null (no falla)
    df = with_audit(spark.read.schema(schema).json(f"{LANDING}/{pattern}")).repartition(4)
    write_table(df, "bronze", table)
    n = read_table(spark, "bronze", table)
    rotas = n.count() - n.na.drop("all", subset=schema.fieldNames()).count()
    print(f"bronze_{table}: {n.count()} filas | filas vacías (JSON roto): {rotas}")

ingest("raw_customers_*.json", RAW_CUSTOMER_SCHEMA, "customers")
ingest("raw_orders_*.json", RAW_ORDER_SCHEMA, "orders")
