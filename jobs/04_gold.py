"""GOLD: 3 data marts para Power BI (se leen de Silver, que ya viene limpio y sin duplicados)."""
from pyspark.sql import functions as F
from config import *

spark = get_spark("gold")
cust = read_table(spark, "silver", "customers")
ords = read_table(spark, "silver", "orders")
# Silver ya incluye los pedidos llegados por streaming (el Silver en Scala lee Bronze histórico + Bronze streaming)

enriched = ords.join(cust.select("customer_id", "full_name", "city", "segment", "age"), "customer_id")
valid = enriched.filter(F.col("delivery_status") != "CANCELLED")

# DM1: ventas
dm_sales = (valid
    .withColumn("year_month", F.date_format("order_date", "yyyy-MM"))
    .groupBy("year_month", "city", "segment", "product_category")
    .agg(F.countDistinct("order_id").alias("total_orders"),
         F.sum("quantity").alias("total_units_sold"),
         F.round(F.sum("gross_amount"), 2).alias("total_gross_revenue"),
         F.round(F.sum("total_order_value"), 2).alias("total_billed_amount"),
         F.round(F.avg("total_order_value"), 2).alias("avg_order_ticket")))
write_table(dm_sales, "gold", "dm_sales_performance")

# DM2: logística / SLA
dm_sla = (enriched
    .groupBy("carrier", "city", "delivery_status")
    .agg(F.count("*").alias("total_shipments"),
         F.round(F.avg("promised_delivery_days"), 2).alias("avg_promised_days"),
         F.round(F.avg("actual_delivery_days"), 2).alias("avg_actual_days"),
         F.round(F.avg("delay_days"), 2).alias("avg_delay_days"),
         F.count("is_on_time").alias("sla_measured_shipments"),     # envíos donde se puede medir el SLA (ya entregados)
         F.round(100 * F.avg(F.col("is_on_time").cast("int")), 2).alias("sla_on_time_pct"),
         F.round(F.avg("shipping_cost"), 2).alias("avg_shipping_cost")))
write_table(dm_sla, "gold", "dm_logistics_sla")

# DM3: cliente 360 + RFM
last_day = valid.agg(F.max("order_date")).first()[0]      # en producción: F.current_date()
dm_rfm = (valid
    .groupBy("customer_id", "full_name", "city", "segment", "age")
    .agg(F.countDistinct("order_id").alias("frequency_orders"),
         F.round(F.sum("total_order_value"), 2).alias("monetary_ltv"),
         F.round(F.avg("total_order_value"), 2).alias("avg_ticket"),
         F.max("order_date").alias("last_order_date"),
         F.round(100 * F.avg(F.col("is_on_time").cast("int")), 2).alias("customer_on_time_experience_pct"))
    .withColumn("recency_days", F.datediff(F.lit(last_day), F.col("last_order_date")))
    .cache())
# Umbrales adaptados a los datos: percentil 75 de frecuencia y de gasto
f75, m75 = dm_rfm.approxQuantile(["frequency_orders", "monetary_ltv"], [0.75], 0.01)
f75, m75 = f75[0], m75[0]
dm_rfm = dm_rfm.withColumn("rfm_tier",
        F.when((F.col("frequency_orders") >= f75) & (F.col("monetary_ltv") >= m75) & (F.col("recency_days") <= 90), "Champion")
         .when(F.col("monetary_ltv") >= m75, "Loyal High-Value")
         .when(F.col("recency_days") > 120, "At Risk / Churn")
         .otherwise("Regular"))
write_table(dm_rfm, "gold", "dm_customer_360_rfm")

# Exportar un CSV por data mart (para subirlos a Power BI web o como copia de seguridad)
for name, df in [("dm_sales_performance", dm_sales), ("dm_logistics_sla", dm_sla),
                 ("dm_customer_360_rfm", dm_rfm)]:
    export_csv(df, name)
print("Gold OK:", dm_sales.count(), dm_sla.count(), dm_rfm.count())
