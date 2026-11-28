"""REGLAS DE LIMPIEZA ÚNICAS. Las usan el batch (03_silver.py) y el streaming (07_streaming.py).
Así lo que se prueba en batch es exactamente lo que corre en tiempo real."""
import re
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StructType, StructField, StringType

# ---------------------------------------------------------------- Esquema RAW (Bronze = todo texto)
CUSTOMER_COLS = ["customer_id", "customerId", "full_name", "email", "phone", "city",
                 "segment", "age", "signup_date", "updated_at"]
ORDER_COLS = ["order_id", "customer_id", "customerId", "order_date", "product_category", "quantity",
              "unit_price", "shipping_cost", "carrier", "delivery_status", "promised_delivery_days",
              "actual_delivery_days", "updated_at", "channel", "coupon_code"]

def _raw_schema(cols):
    return StructType([StructField(c, StringType(), True) for c in cols]
                      + [StructField("_corrupt_record", StringType(), True)])
RAW_CUSTOMER_SCHEMA = _raw_schema(CUSTOMER_COLS)
RAW_ORDER_SCHEMA = _raw_schema(ORDER_COLS)

def raw_options(reader, schema):
    """Lectura tolerante: todo como texto; líneas rotas -> columna _corrupt_record."""
    return (reader.schema(schema).option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record"))

def with_audit(df):
    return (df.withColumn("_ingestion_timestamp", F.current_timestamp())
              .withColumn("_source_file", F.col("_metadata.file_path")))

# ---------------------------------------------------------------- Utilidades de limpieza
NULL_TOKENS = ["", "null", "none", "n/a", "na", "#n/a", "nan", "-", "--", "s/d", "sin dato"]

def _c(x):
    return F.col(x) if isinstance(x, str) else x

def clean_null(x):
    """trim + los 'nulos disfrazados' (N/A, -, NULL, '') pasan a null de verdad."""
    t = F.trim(_c(x))
    return F.when(F.lower(t).isin(NULL_TOKENS), F.lit(None).cast("string")).otherwise(t)

def _py_key(s):
    s = s.lower()
    for a, b in zip("áéíóúüñ", "aeiouun"):
        s = s.replace(a, b)
    return re.sub(r"[^a-z0-9]", "", s)

def norm_key(x):
    t = F.translate(F.lower(F.trim(_c(x))), "áéíóúüñ", "aeiouun")
    return F.regexp_replace(t, "[^a-z0-9]", "")

def canon(x, synonyms, default=None):
    """Valor canónico a partir de sinónimos + tolerancia a erratas (distancia de Levenshtein)."""
    key = norm_key(clean_null(x))
    chain = None
    for canonical, syns in synonyms.items():
        for s in syns:
            k = _py_key(s)
            maxd = 1 if len(k) <= 5 else 2
            cond = F.levenshtein(key, F.lit(k)) <= maxd
            chain = F.when(cond, F.lit(canonical)) if chain is None else chain.when(cond, F.lit(canonical))
    return chain.otherwise(F.lit(default).cast("string"))

def norm_id(x, prefix, fmt):
    """'cust-12', ' CUST0012 ', '12' -> 'CUST-0012'. Sin dígitos -> null."""
    digits = F.regexp_extract(clean_null(x), r"(\d+)", 1)
    return F.when(digits != "", F.format_string(f"{prefix}-{fmt}", digits.cast("long")))

def parse_date(x):
    s = clean_null(x)
    parsed = [F.to_date(F.to_timestamp(s, "yyyy-MM-dd'T'HH:mm:ss"))]
    parsed += [F.to_date(s, f) for f in ["yyyy-MM-dd", "dd/MM/yyyy", "dd-MM-yyyy", "yyyy/MM/dd", "dd.MM.yyyy"]]
    return F.coalesce(*parsed)

def parse_ts(x):
    s = clean_null(x)
    return F.coalesce(F.to_timestamp(s, "yyyy-MM-dd'T'HH:mm:ss"), F.to_timestamp(s, "yyyy-MM-dd HH:mm:ss"))

def parse_number(x):
    """'1.234,56 €' -> 1234.56 | '12,5' -> 12.5 | '12.5 EUR' -> 12.5 | 'abc' -> null.
    Regla: si hay coma, la coma es el decimal y los puntos son miles."""
    s = F.regexp_replace(clean_null(x), r"[^0-9,.\-]", "")
    s = F.when(s.contains(","), F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", ".")).otherwise(s)
    return F.when(s != "", s).cast("double")

def latest_per_key(df, key, ts_col, *tie_cols):
    """Última versión de cada clave: la más reciente por ts_col (los null pierden).
    tie_cols desempata de forma determinista, para que dos ejecuciones den siempre el mismo resultado."""
    w = Window.partitionBy(key).orderBy(F.col(ts_col).desc_nulls_last(), *[F.col(c).desc_nulls_last() for c in tie_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

# ---------------------------------------------------------------- Catálogos canónicos (conocimiento de negocio)
CITY_SYN = {"Madrid": ["madrid"], "Barcelona": ["barcelona"], "Valencia": ["valencia"], "Sevilla": ["sevilla"],
            "Bilbao": ["bilbao"], "Zaragoza": ["zaragoza"], "Málaga": ["malaga"],
            "Palma": ["palma", "palma de mallorca"], "Valladolid": ["valladolid"]}
SEGMENT_SYN = {"VIP": ["vip", "premium"], "ESTANDAR": ["estandar", "standard"], "BASICO": ["basico", "basic"]}
CATEGORY_SYN = {"Electrónica": ["electronica", "electronics"], "Hogar": ["hogar", "home"], "Moda": ["moda", "fashion"],
                "Deportes": ["deportes", "sports"], "Alimentación": ["alimentacion", "food"]}
CARRIER_SYN = {"ExpressIberia": ["expressiberia"], "TransNorte": ["transnorte"], "EcoLogix": ["ecologix"],
               "RápidoSur": ["rapidosur"]}
STATUS_SYN = {"DELIVERED": ["delivered", "entregado", "entregada"],
              "IN_TRANSIT": ["intransit", "entransito", "encamino", "shipped", "enviado"],
              "CANCELLED": ["cancelled", "canceled", "cancelado", "cancelada"],
              "RETURNED": ["returned", "devuelto", "devuelta"],
              "CREATED": ["created", "creado", "pendiente", "pending", "nuevo"]}

EMAIL_RE = r"^[a-z0-9._%+\-]+@[a-z0-9\-]+(\.[a-z0-9\-]+)*\.[a-z]{2,}$"

# ---------------------------------------------------------------- Cuarentena
def _rejects(df):
    return (df.select("reject_reason", "raw_record", "_source_file", "_ingestion_timestamp")
              .withColumn("quarantined_at", F.current_timestamp()))

def _with_raw(raw, cols):
    return raw.withColumn("raw_record", F.coalesce(F.col("_corrupt_record"),
                                                   F.to_json(F.struct(*[F.col(c) for c in cols]))))

# ---------------------------------------------------------------- CLIENTES
def clean_customers(raw):
    """raw (Bronze) -> (clientes_validos, cuarentena)."""
    b = _with_raw(raw, CUSTOMER_COLS)
    corrupt = b.filter("_corrupt_record IS NOT NULL").withColumn("reject_reason", F.lit("corrupt_json"))
    rows = b.filter("_corrupt_record IS NULL")

    is_test = (F.lower(F.coalesce("full_name", F.lit(""))).contains("test")
               | F.lower(F.coalesce("email", F.lit(""))).startswith("test@"))
    digits = F.regexp_replace(clean_null("phone"), r"[^0-9]", "")
    last9 = F.when(F.length(digits) >= 9, F.substring(digits, -9, 9))
    age = parse_number("age").cast("int")

    n = (rows.withColumn("is_test", is_test)
         .withColumn("customer_id", norm_id(F.coalesce("customer_id", "customerId"), "CUST", "%04d"))
         .withColumn("full_name", F.initcap(F.regexp_replace(clean_null("full_name"), r"\s+", " ")))
         .withColumn("_email", F.lower(F.regexp_replace(clean_null("email"), r"\s+", "")))
         .withColumn("email_valid", F.col("_email").rlike(EMAIL_RE))
         .withColumn("email", F.when(F.col("email_valid"), F.col("_email")))
         .withColumn("phone", F.when(last9.rlike("^[6-9]"), last9))
         .withColumn("city", canon("city", CITY_SYN, "Desconocida"))
         .withColumn("segment", canon("segment", SEGMENT_SYN, "SIN_SEGMENTO"))
         .withColumn("age", F.when(age.between(18, 100), age))          # edad imposible -> null (el cliente se conserva)
         .withColumn("signup_date", parse_date("signup_date"))
         .withColumn("updated_ts", parse_ts("updated_at")))      # null = versión desconocida: pierde frente a las fechadas

    bad = (n.withColumn("reject_reason",
                        F.when(F.col("is_test"), "test_record")
                         .when(F.col("customer_id").isNull(), "missing_customer_id"))
           .filter("reject_reason IS NOT NULL"))
    good = n.filter(~F.col("is_test") & F.col("customer_id").isNotNull())
    valid = (latest_per_key(good, "customer_id", "updated_ts", "_source_file", "raw_record")
             .select("customer_id", "full_name", "email", "email_valid", "phone", "city", "segment",
                     "age", "signup_date", F.coalesce("updated_ts", "_ingestion_timestamp").alias("updated_at"))
             .withColumn("processed_at", F.current_timestamp()))
    return valid, _rejects(corrupt.unionByName(bad, allowMissingColumns=True))

# ---------------------------------------------------------------- PEDIDOS
ORDER_SILVER_COLS = ["order_id", "customer_id", "order_date", "product_category", "quantity", "unit_price",
                     "shipping_cost", "gross_amount", "total_order_value", "carrier", "delivery_status",
                     "promised_delivery_days", "actual_delivery_days", "actual_days_imputed", "delay_days",
                     "is_on_time", "updated_at"]

def clean_orders(raw, customers):
    """raw (Bronze o micro-batch) + DF con columna customer_id de clientes válidos -> (validos, cuarentena)."""
    b = _with_raw(raw, ORDER_COLS)
    corrupt = b.filter("_corrupt_record IS NOT NULL").withColumn("reject_reason", F.lit("corrupt_json"))
    rows = b.filter("_corrupt_record IS NULL")

    delivered = F.col("delivery_status").isin("DELIVERED", "RETURNED")
    n = (rows
         .withColumn("is_test", F.lower(F.coalesce("order_id", F.lit(""))).contains("test")
                     | F.lower(F.coalesce("customer_id", F.lit(""))).contains("test"))
         .withColumn("order_id", norm_id("order_id", "ORD", "%06d"))
         .withColumn("customer_id", norm_id(F.coalesce("customer_id", "customerId"), "CUST", "%04d"))
         .withColumn("order_date", parse_date("order_date"))
         .withColumn("product_category", canon("product_category", CATEGORY_SYN, "Otros"))
         .withColumn("carrier", canon("carrier", CARRIER_SYN, "Otros"))
         .withColumn("delivery_status", canon("delivery_status", STATUS_SYN, "UNKNOWN"))
         .withColumn("quantity", parse_number("quantity").cast("int"))
         .withColumn("unit_price", F.round(parse_number("unit_price"), 2))
         .withColumn("shipping_cost", F.round(parse_number("shipping_cost"), 2))
         .withColumn("shipping_cost", F.when(F.col("shipping_cost") >= 0, F.col("shipping_cost")))
         .withColumn("promised_delivery_days", parse_number("promised_delivery_days").cast("int"))
         .withColumn("promised_delivery_days", F.when(F.col("promised_delivery_days") > 0, F.col("promised_delivery_days")))
         .withColumn("actual_delivery_days", parse_number("actual_delivery_days").cast("int"))
         .withColumn("actual_delivery_days", F.when(F.col("actual_delivery_days") > 0, F.col("actual_delivery_days")))
         .withColumn("updated_ts", parse_ts("updated_at")))

    no_id = (n.filter(F.col("order_id").isNull() & ~F.col("is_test"))
             .withColumn("reject_reason", F.lit("missing_order_id")))
    tests = n.filter("is_test").withColumn("reject_reason", F.lit("test_record"))
    # 1) última versión de cada pedido (duplicados y reenvíos se descartan aquí)
    latest = latest_per_key(n.filter("order_id IS NOT NULL AND NOT is_test"), "order_id", "updated_ts", "_source_file", "raw_record")
    # 2) validación -> motivo de rechazo (el primero que aplique)
    cust = customers.select("customer_id").distinct().withColumn("_cust_ok", F.lit(True))
    checked = (latest.join(F.broadcast(cust), "customer_id", "left")
        .withColumn("reject_reason",
            F.when(F.col("customer_id").isNull(), "missing_customer")
             .when(F.col("order_date").isNull(), "invalid_date")
             .when(F.col("order_date") > F.current_date(), "future_date")
             .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity")
             .when(F.col("quantity") > 100, "quantity_outlier")
             .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "invalid_price")
             .when(F.col("unit_price") > 5000, "price_outlier")
             .when(F.col("_cust_ok").isNull(), "orphan_customer")))

    valid = (checked.filter("reject_reason IS NULL")
        # entregado/devuelto sin días reales -> imputamos los prometidos (y lo marcamos)
        .withColumn("actual_days_imputed", delivered & F.col("actual_delivery_days").isNull()
                    & F.col("promised_delivery_days").isNotNull())
        .withColumn("actual_delivery_days", F.when(F.col("actual_days_imputed"), F.col("promised_delivery_days"))
                    .otherwise(F.col("actual_delivery_days")))
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("total_order_value", F.round(F.col("gross_amount") + F.coalesce("shipping_cost", F.lit(0.0)), 2))
        .withColumn("delay_days", F.col("actual_delivery_days") - F.col("promised_delivery_days"))
        .withColumn("is_on_time", F.col("delay_days") <= 0)       # null si el pedido aún no se ha entregado
        .withColumn("updated_at", F.coalesce("updated_ts", "_ingestion_timestamp"))
        .select(*ORDER_SILVER_COLS))
    rejected = _rejects(corrupt.unionByName(no_id, allowMissingColumns=True)
                        .unionByName(tests, allowMissingColumns=True)
                        .unionByName(checked.filter("reject_reason IS NOT NULL"), allowMissingColumns=True))
    return valid, rejected
