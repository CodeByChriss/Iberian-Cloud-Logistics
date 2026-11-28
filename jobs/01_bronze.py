"""BRONZE: guardar lo que llega TAL CUAL (todo texto) + auditoría. No se limpia ni se rechaza nada."""
from pyspark.sql import functions as F
from config import *
from cleaning import RAW_CUSTOMER_SCHEMA, RAW_ORDER_SCHEMA, raw_options, with_audit

spark = get_spark("bronze")

def ingest(pattern, schema, table):
    df = with_audit(raw_options(spark.read, schema).json(f"{LANDING}/{pattern}")).repartition(4)
    write_table(df, "bronze", table)
    n = read_table(spark, "bronze", table)
    print(f"bronze_{table}: {n.count()} filas | líneas corruptas: {n.filter('_corrupt_record IS NOT NULL').count()}")

ingest("raw_customers_*.json", RAW_CUSTOMER_SCHEMA, "customers")
ingest("raw_orders_*.json", RAW_ORDER_SCHEMA, "orders")
