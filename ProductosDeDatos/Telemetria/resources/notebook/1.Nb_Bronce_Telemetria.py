# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 1 · Bronce Telemetría (Structured Streaming con availableNow)
# MAGIC
# MAGIC Lee el volumen de llegada como un stream de archivos CSV con esquema explícito (StructType, todo como texto) y agrega las filas nuevas a `bronce.lecturas` con `_archivo` y `_fecha_ingesta`. Usa `trigger(availableNow=True)` + `awaitTermination()`: procesa lo pendiente y termina.
# MAGIC
# MAGIC **Lee:** `/Volumes/<catalogo>/landing/<volumen_eventos>/lecturas_*.csv`
# MAGIC
# MAGIC **Escribe:** `<catalogo>.bronce.lecturas` y el checkpoint `bronce_lecturas`
# MAGIC
# MAGIC **Idempotencia:** el checkpoint recuerda qué archivos ya leyó; cada archivo entra una sola vez aunque el job corra muchas veces.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros y rutas

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen_eventos", "eventos", "Volumen de llegada")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen_eventos = dbutils.widgets.get("volumen_eventos").strip()
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints").strip()

ruta_eventos = f"/Volumes/{catalogo}/landing/{volumen_eventos}/"
ruta_checkpoint = f"/Volumes/{catalogo}/bronce/{volumen_checkpoints}/bronce_lecturas"
tabla_bronce = f"{catalogo}.bronce.lecturas"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Esquema explícito

# COMMAND ----------

lecturas_schema = StructType([
    StructField("lectura_id", StringType(), nullable=True),
    StructField("dispositivo_id", StringType(), nullable=True),
    StructField("fecha_lectura", StringType(), nullable=True),
    StructField("temperatura", StringType(), nullable=True),
    StructField("humedad", StringType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream archivos → bronce
# MAGIC `pathGlobFilter` ignora cualquier archivo que no se llame lecturas_*.csv. awaitTermination() hace que la celda espere hasta que el stream termine. Sin eso, el job pasaría a plata antes de que bronce acabe

# COMMAND ----------

filas_antes = spark.table(tabla_bronce).count() if spark.catalog.tableExists(tabla_bronce) else 0

(
    spark.readStream.format("csv")
    .option("header", "true")
    .option("pathGlobFilter", "lecturas_*.csv")
    .schema(lecturas_schema)
    .load(ruta_eventos)
    .withColumn("_archivo", F.col("_metadata.file_name"))
    .withColumn("_fecha_ingesta", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", ruta_checkpoint)
    .trigger(availableNow=True)
    .toTable(tabla_bronce)
    .awaitTermination()
)

filas_despues = spark.table(tabla_bronce).count()
print(f"Filas nuevas: {filas_despues - filas_antes}")  
print(f"Total en bronce: {filas_despues}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revisión

# COMMAND ----------

display(spark.sql(f"SELECT _archivo, count(*) AS Filas FROM {tabla_bronce} GROUP BY _archivo ORDER BY _archivo"))
