#!/bin/bash
# Lanza el Silver (Scala) con spark-shell. Uso: ./run_silver.sh   (usa BASE_PATH, TABLE_FORMAT y SPARK_MASTER del entorno)
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
SCALA_FILE="${1:-$HERE/../scala/Silver.scala}"
FORMAT="${TABLE_FORMAT:-delta}"
ARGS=(--driver-java-options "-Dfile.encoding=UTF-8" --conf spark.executor.extraJavaOptions=-Dfile.encoding=UTF-8)   # el contenedor usa locale ASCII: sin esto las tildes del .scala se leen mal
if [ -n "$SPARK_MASTER" ]; then
  ARGS+=(--master "$SPARK_MASTER" --conf "spark.driver.host=${SPARK_DRIVER_HOST:-localhost}" --conf spark.driver.bindAddress=0.0.0.0)
else
  ARGS+=(--master "local[2]")
fi
if [ "$FORMAT" = "delta" ]; then
  ARGS+=(--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
         --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog)
  [ -z "$DELTA_JARS_PRESENT" ] && ARGS+=(--packages io.delta:delta-spark_2.12:3.2.1)
fi
LOG="$(mktemp)"
# '< /dev/null' hace que el shell termine al acabar el fichero
spark-shell "${ARGS[@]}" -i "$SCALA_FILE" < /dev/null 2>&1 | tee "$LOG"
# spark-shell no devuelve error si una línea falla: comprobamos la marca final
grep -q "^SILVER_OK" "$LOG" || { echo "ERROR: el Silver en Scala no terminó correctamente"; exit 1; }
