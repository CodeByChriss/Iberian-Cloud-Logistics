"""Piezas compartidas por los jobs de Python: esquema RAW de Bronze (todo texto), auditoría y un limpiador de nulos.
La LIMPIEZA de verdad (Silver) está en scala/Silver.scala."""
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

# ---------------------------------------------------------------- Esquema RAW (Bronze = todo texto)
CUSTOMER_COLS = ["customer_id", "customerId", "full_name", "email", "phone", "city",
                 "segment", "age", "signup_date", "updated_at"]
ORDER_COLS = ["order_id", "customer_id", "customerId", "order_date", "product_category", "quantity",
              "unit_price", "shipping_cost", "carrier", "delivery_status", "promised_delivery_days",
              "actual_delivery_days", "updated_at", "channel", "coupon_code"]

def _raw_schema(cols):
    return StructType([StructField(c, StringType(), True) for c in cols])
RAW_CUSTOMER_SCHEMA = _raw_schema(CUSTOMER_COLS)
RAW_ORDER_SCHEMA = _raw_schema(ORDER_COLS)

def with_audit(df):
    return (df.withColumn("_ingestion_timestamp", F.current_timestamp())
              .withColumn("_source_file", F.col("_metadata.file_path")))

# ---------------------------------------------------------------- Nulos disfrazados (lo usa la auditoría)
NULL_TOKENS = ["", "null", "none", "n/a", "na", "#n/a", "nan", "-", "--", "s/d", "sin dato"]

def clean_null(x):
    """trim + los 'nulos disfrazados' (N/A, -, NULL, '') pasan a null de verdad."""
    t = F.trim(F.col(x) if isinstance(x, str) else x)
    return F.when(F.lower(t).isin(NULL_TOKENS), F.lit(None).cast("string")).otherwise(t)
