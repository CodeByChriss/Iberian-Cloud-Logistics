"""Auditoría de calidad sobre BRONZE (datos para el informe: 'antes de limpiar')."""
from pyspark.sql import functions as F
from config import *
from cleaning import clean_null, canon, CITY_SYN, CATEGORY_SYN, CARRIER_SYN, STATUS_SYN

spark = get_spark("audit")
# 'customerId' = nombre alternativo de la clave en algunos ficheros (schema drift)
c = (read_table(spark, "bronze", "customers").filter("_corrupt_record IS NULL")
     .withColumn("customer_id", F.coalesce("customer_id", "customerId")))
o = (read_table(spark, "bronze", "orders").filter("_corrupt_record IS NULL")
     .withColumn("customer_id", F.coalesce("customer_id", "customerId")))
bc, bo = read_table(spark, "bronze", "customers"), read_table(spark, "bronze", "orders")

def nulls(df, cols):
    """Nulos reales + nulos disfrazados ('N/A', '-', '')."""
    r = df.agg(*[F.sum(F.when(clean_null(x).isNull(), 1).otherwise(0)).alias(x) for x in cols]).first()
    return {x: r[x] for x in cols}

print("== CLIENTES ==  filas:", bc.count(), "| JSON corrupto:", bc.filter("_corrupt_record IS NOT NULL").count())
print("nulos (incl. 'N/A','-',''):", nulls(c, ["customer_id", "full_name", "email", "phone", "city", "segment", "age"]))
print("customer_id con formato no estándar:", c.filter(~F.col("customer_id").rlike(r"^CUST-\d{4}$")).count())
print("email sin formato válido:", c.filter(clean_null("email").isNotNull() & ~F.lower(F.trim("email")).rlike(r"^[a-z0-9._%+\-]+@[a-z0-9\-]+(\.[a-z0-9\-]+)*\.[a-z]{2,}$")).count())
print("edades imposibles (<18 o >100):", c.filter((F.col("age").cast("double") < 18) | (F.col("age").cast("double") > 100)).count())
print("fechas signup NO ISO:", c.filter(~F.col("signup_date").rlike(r"^\d{4}-\d{2}-\d{2}$")).count())
print("variantes distintas de 'city':", c.select("city").distinct().count(), "-> canónicas:", len(CITY_SYN))
print("variantes distintas de 'segment':", c.select("segment").distinct().count(), "-> canónicas: 3 + sin segmento")
print("filas repetidas (mismo id normalizado):", c.count() - c.select(F.upper(F.regexp_replace(F.trim("customer_id"), "[^0-9]", ""))).distinct().count())

print("\n== PEDIDOS ==  filas:", bo.count(), "| JSON corrupto:", bo.filter("_corrupt_record IS NOT NULL").count())
print("nulos:", nulls(o, ["order_id", "customer_id", "order_date", "quantity", "unit_price", "shipping_cost", "carrier", "actual_delivery_days"]))
print("order_id formato no estándar:", o.filter(~F.col("order_id").rlike(r"^ORD-\d{6}$")).count())
print("order_date NO ISO (otros formatos/invalid):", o.filter(~F.col("order_date").rlike(r"^\d{4}-\d{2}-\d{2}$")).count())
print("quantity <= 0:", o.filter(F.col("quantity").cast("double") <= 0).count(), "| texto no numérico:", o.filter(F.col("quantity").cast("double").isNull() & clean_null("quantity").isNotNull()).count())
print("unit_price <= 0:", o.filter(F.col("unit_price").cast("double") <= 0).count(), "| texto con coma/€/EUR:", o.filter(F.col("unit_price").rlike(r"[,€A-Za-z]")).count())
for col, syn in [("product_category", CATEGORY_SYN), ("carrier", CARRIER_SYN), ("delivery_status", STATUS_SYN)]:
    print(f"variantes distintas de '{col}':", o.select(col).distinct().count(), "-> canónicas:", len(syn))
print("columnas nuevas (schema drift): channel presente en", o.filter("channel IS NOT NULL").count(), "filas")
print("order_id repetidos (reenvíos/versiones):", o.count() - o.select(F.regexp_replace(F.trim("order_id"), "[^0-9]", "")).distinct().count())
