// SILVER en Scala (solo DataFrames): lee Bronze, limpia, se queda con la última versión y valida.
// Lo inválido simplemente NO pasa a Silver (no hay cuarentena). Se lanza con jobs/run_silver.sh
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

// ===== IO_BEGIN (en Fabric solo cambia este bloque) =====
val fmt  = sys.env.getOrElse("TABLE_FORMAT", "delta")
val base = sys.env.getOrElse("BASE_PATH", "/data")
def readTable(layer: String, name: String): DataFrame = spark.read.format(fmt).load(s"$base/lakehouse/$layer/$name")
def writeTable(df: DataFrame, layer: String, name: String): Unit = df.write.format(fmt).mode("overwrite").save(s"$base/lakehouse/$layer/$name")
def tableExists(layer: String, name: String): Boolean = scala.util.Try(readTable(layer, name)).isSuccess
// ===== IO_END =====

spark.conf.set("spark.sql.shuffle.partitions", "4")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")   // fecha mal formateada -> null (no error)
spark.conf.set("spark.sql.ansi.enabled", "false")                  // cast inválido -> null (no error)

// ---------------------------------------------------------------- Utilidades
val nullTokens = Seq("", "null", "none", "n/a", "na", "#n/a", "nan", "-", "--", "s/d", "sin dato")

// trim + "nulos disfrazados" (N/A, -, '') -> null de verdad
def cleanNull(c: Column): Column = {
  val t = trim(c)
  when(lower(t).isin(nullTokens: _*), lit(null).cast("string")).otherwise(t)
}

// clave de comparación: minúsculas, sin tildes y solo letras/números
def normKey(c: Column): Column =
  regexp_replace(translate(lower(trim(c)), "áéíóúüñ", "aeiouun"), "[^a-z0-9]", "")

def keyOf(s: String): String =
  s.toLowerCase.map(ch => "áéíóúüñ".indexOf(ch) match { case -1 => ch; case i => "aeiouun"(i) })
   .filter(ch => (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9'))

// valor canónico a partir de sinónimos, tolerando erratas (distancia de Levenshtein)
def canon(c: Column, synonyms: Seq[(String, Seq[String])], default: String): Column = {
  val key = normKey(cleanNull(c))
  val conds = for ((canonical, syns) <- synonyms; s <- syns) yield {
    val k = keyOf(s)
    val maxDist = if (k.length <= 5) 1 else 2
    (levenshtein(key, lit(k)) <= maxDist, canonical)
  }
  conds.tail.foldLeft(when(conds.head._1, lit(conds.head._2))) { case (acc, (cond, v)) => acc.when(cond, lit(v)) }
       .otherwise(lit(default))
}

// 'cust-12', ' CUST0012 ', '12' -> 'CUST-0012' (sin dígitos -> null)
def normId(c: Column, prefix: String, digitsFmt: String): Column = {
  val digits = regexp_extract(cleanNull(c), "(\\d+)", 1)
  when(digits =!= "", format_string(s"$prefix-$digitsFmt", digits.cast("long")))
}

def parseDate(c: Column): Column = {
  val s = cleanNull(c)
  val formats = Seq("yyyy-MM-dd", "dd/MM/yyyy", "dd-MM-yyyy", "yyyy/MM/dd", "dd.MM.yyyy")
  coalesce((to_date(to_timestamp(s, "yyyy-MM-dd'T'HH:mm:ss")) +: formats.map(f => to_date(s, f))): _*)
}

def parseTs(c: Column): Column = {
  val s = cleanNull(c)
  coalesce(to_timestamp(s, "yyyy-MM-dd'T'HH:mm:ss"), to_timestamp(s, "yyyy-MM-dd HH:mm:ss"))
}

// '1.234,56 €' -> 1234.56 | '12,5' -> 12.5 | '12.5 EUR' -> 12.5 | 'abc' -> null  (si hay coma, la coma es el decimal)
def parseNumber(c: Column): Column = {
  val s0 = regexp_replace(cleanNull(c), "[^0-9,.\\-]", "")
  val s  = when(s0.contains(","), regexp_replace(regexp_replace(s0, "\\.", ""), ",", ".")).otherwise(s0)
  when(s =!= "", s).cast("double")
}

// última versión de cada clave (los null en la fecha pierden). tieCols desempata cuando la fecha coincide:
// sin ellas, dos ejecuciones podrían quedarse con versiones distintas (resultados que cambian solos)
def latestPerKey(df: DataFrame, key: String, tsCol: String, tieCols: String*): DataFrame = {
  val order = col(tsCol).desc_nulls_last +: tieCols.map(c => col(c).desc_nulls_last)
  df.withColumn("_rn", row_number().over(Window.partitionBy(key).orderBy(order: _*)))
    .filter("_rn = 1").drop("_rn")
}

// ---------------------------------------------------------------- Catálogos (conocimiento de negocio)
val citySyn = Seq("Madrid" -> Seq("madrid"), "Barcelona" -> Seq("barcelona"), "Valencia" -> Seq("valencia"),
  "Sevilla" -> Seq("sevilla"), "Bilbao" -> Seq("bilbao"), "Zaragoza" -> Seq("zaragoza"), "Málaga" -> Seq("malaga"),
  "Palma" -> Seq("palma", "palma de mallorca"), "Valladolid" -> Seq("valladolid"))
val segmentSyn  = Seq("VIP" -> Seq("vip", "premium"), "ESTANDAR" -> Seq("estandar", "standard"), "BASICO" -> Seq("basico", "basic"))
val categorySyn = Seq("Electrónica" -> Seq("electronica", "electronics"), "Hogar" -> Seq("hogar", "home"),
  "Moda" -> Seq("moda", "fashion"), "Deportes" -> Seq("deportes", "sports"), "Alimentación" -> Seq("alimentacion", "food"))
val carrierSyn  = Seq("ExpressIberia" -> Seq("expressiberia"), "TransNorte" -> Seq("transnorte"),
  "EcoLogix" -> Seq("ecologix"), "RápidoSur" -> Seq("rapidosur"))
val statusSyn   = Seq("DELIVERED" -> Seq("delivered", "entregado", "entregada"),
  "IN_TRANSIT" -> Seq("intransit", "entransito", "encamino", "shipped", "enviado"),
  "CANCELLED" -> Seq("cancelled", "canceled", "cancelado", "cancelada"),
  "RETURNED" -> Seq("returned", "devuelto", "devuelta"),
  "CREATED" -> Seq("created", "creado", "pendiente", "pending", "nuevo"))

val emailRe = "^[a-z0-9._%+\\-]+@[a-z0-9\\-]+(\\.[a-z0-9\\-]+)*\\.[a-z]{2,}$"

// ---------------------------------------------------------------- CLIENTES
def cleanCustomers(raw: DataFrame): DataFrame = {
  val isTest = lower(coalesce(col("full_name"), lit(""))).contains("test") ||
               lower(coalesce(col("email"), lit(""))).startsWith("test@")
  val digits = regexp_replace(cleanNull(col("phone")), "[^0-9]", "")
  val last9  = when(length(digits) >= 9, substring(digits, -9, 9))
  val age    = parseNumber(col("age")).cast("int")

  val n = raw
    .withColumn("is_test", isTest)
    .withColumn("customer_id", normId(coalesce(col("customer_id"), col("customerId")), "CUST", "%04d"))
    .withColumn("full_name", initcap(regexp_replace(cleanNull(col("full_name")), "\\s+", " ")))
    .withColumn("_email", lower(regexp_replace(cleanNull(col("email")), "\\s+", "")))
    .withColumn("email_valid", col("_email").rlike(emailRe))
    .withColumn("email", when(col("email_valid"), col("_email")))          // email inválido -> null (el cliente se conserva)
    .withColumn("phone", when(last9.rlike("^[6-9]"), last9))
    .withColumn("city", canon(col("city"), citySyn, "Desconocida"))
    .withColumn("segment", canon(col("segment"), segmentSyn, "SIN_SEGMENTO"))
    .withColumn("age", when(age.between(18, 100), age))                    // edad imposible -> null (el cliente se conserva)
    .withColumn("signup_date", parseDate(col("signup_date")))
    .withColumn("updated_ts", parseTs(col("updated_at")))

  val good = n.filter(!col("is_test") && col("customer_id").isNotNull)     // fuera: pruebas, JSON roto (todo null) y sin id
  latestPerKey(good, "customer_id", "updated_ts", "_source_file", "full_name", "email", "phone", "city", "segment", "age")
    .select(col("customer_id"), col("full_name"), col("email"), col("email_valid"), col("phone"), col("city"),
            col("segment"), col("age"), col("signup_date"),
            coalesce(col("updated_ts"), col("_ingestion_timestamp")).alias("updated_at"))
    .withColumn("processed_at", current_timestamp())
}

// ---------------------------------------------------------------- PEDIDOS
def cleanOrders(raw: DataFrame, customers: DataFrame): DataFrame = {
  val delivered = col("delivery_status").isin("DELIVERED", "RETURNED")
  val n = raw
    .withColumn("is_test", lower(coalesce(col("order_id"), lit(""))).contains("test") ||
                           lower(coalesce(col("customer_id"), lit(""))).contains("test"))
    .withColumn("order_id", normId(col("order_id"), "ORD", "%06d"))
    .withColumn("customer_id", normId(coalesce(col("customer_id"), col("customerId")), "CUST", "%04d"))
    .withColumn("order_date", parseDate(col("order_date")))
    .withColumn("product_category", canon(col("product_category"), categorySyn, "Otros"))
    .withColumn("carrier", canon(col("carrier"), carrierSyn, "Otros"))
    .withColumn("delivery_status", canon(col("delivery_status"), statusSyn, "UNKNOWN"))
    .withColumn("quantity", parseNumber(col("quantity")).cast("int"))
    .withColumn("unit_price", round(parseNumber(col("unit_price")), 2))
    .withColumn("shipping_cost", round(parseNumber(col("shipping_cost")), 2))
    .withColumn("shipping_cost", when(col("shipping_cost") >= 0, col("shipping_cost")))
    .withColumn("promised_delivery_days", parseNumber(col("promised_delivery_days")).cast("int"))
    .withColumn("promised_delivery_days", when(col("promised_delivery_days") > 0, col("promised_delivery_days")))
    .withColumn("actual_delivery_days", parseNumber(col("actual_delivery_days")).cast("int"))
    .withColumn("actual_delivery_days", when(col("actual_delivery_days") > 0, col("actual_delivery_days")))
    .withColumn("updated_ts", parseTs(col("updated_at")))

  // 1) última versión de cada pedido (duplicados y reenvíos desaparecen aquí)
  val latest = latestPerKey(n.filter(col("order_id").isNotNull && !col("is_test")),
                            "order_id", "updated_ts", "_source_file", "delivery_status", "order_date", "quantity", "unit_price",
                            "shipping_cost", "actual_delivery_days")
  // 2) validar: el join (inner) con clientes quita pedidos sin cliente y de clientes que no existen
  val custIds = customers.select("customer_id").distinct()
  latest.join(broadcast(custIds), Seq("customer_id"))
    .filter(col("order_date").isNotNull && col("order_date") <= current_date())
    .filter(col("quantity").between(1, 100))
    .filter(col("unit_price") > 0 && col("unit_price") <= 5000)
    // entregado/devuelto sin días reales -> imputamos los prometidos (y lo marcamos)
    .withColumn("actual_days_imputed", delivered && col("actual_delivery_days").isNull && col("promised_delivery_days").isNotNull)
    .withColumn("actual_delivery_days", when(col("actual_days_imputed"), col("promised_delivery_days")).otherwise(col("actual_delivery_days")))
    .withColumn("gross_amount", round(col("quantity") * col("unit_price"), 2))
    .withColumn("total_order_value", round(col("gross_amount") + coalesce(col("shipping_cost"), lit(0.0)), 2))
    .withColumn("delay_days", col("actual_delivery_days") - col("promised_delivery_days"))
    .withColumn("is_on_time", col("delay_days") <= 0)                       // null si aún no se ha entregado
    .withColumn("updated_at", coalesce(col("updated_ts"), col("_ingestion_timestamp")))
    .select("order_id", "customer_id", "order_date", "product_category", "quantity", "unit_price", "shipping_cost",
            "gross_amount", "total_order_value", "carrier", "delivery_status", "promised_delivery_days",
            "actual_delivery_days", "actual_days_imputed", "delay_days", "is_on_time", "updated_at")
}

// ---------------------------------------------------------------- Ejecución
val bronzeCustomers = readTable("bronze", "customers")
val bronzeOrders = {
  val b = readTable("bronze", "orders")                                    // histórico + lo llegado por streaming
  if (tableExists("bronze", "orders_stream")) b.unionByName(readTable("bronze", "orders_stream"), allowMissingColumns = true) else b
}

writeTable(cleanCustomers(bronzeCustomers), "silver", "customers")
val silverCustomers = readTable("silver", "customers")                     // releemos: corta el plan de ejecución
writeTable(cleanOrders(bronzeOrders, silverCustomers), "silver", "orders")
val silverOrders = readTable("silver", "orders")

val nbc = bronzeCustomers.count(); val nsc = silverCustomers.count()
val nbo = bronzeOrders.count();    val nso = silverOrders.count()
println(s"CLIENTES: bronze=$nbc -> silver=$nsc | descartados=${nbc - nsc}")
println(s"PEDIDOS : bronze=$nbo -> silver=$nso | descartados=${nbo - nso}")
println(s"Pedidos Silver con días de entrega imputados: ${silverOrders.filter("actual_days_imputed").count()}")
println("SILVER_OK")
