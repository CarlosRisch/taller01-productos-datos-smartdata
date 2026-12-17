# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 2 · Plata Telemetría (foreachBatch + MERGE)
# MAGIC
# MAGIC Lee `bronce.lecturas` como stream con availableNow y su propio checkpoint. A cada micro-batch le aplica las reglas de calidad y lo inserta en `plata.lecturas` con MERGE … WHEN NOT MATCHED THEN INSERT por `LecturaId`.
# MAGIC
# MAGIC | Regla | Qué se hace |
# MAGIC |---|---|
# MAGIC | Limpieza | DispositivoId en minúscula y sin espacios; FechaLectura a TIMESTAMP; Temperatura y Humedad a DOUBLE |
# MAGIC | Se descarta | Temperatura vacía o fuera de -40 a 80 °C |
# MAGIC | Duplicados | Una fila por LecturaId en el micro-batch; MERGE por LecturaId contra la tabla |
# MAGIC | Columna calculada | EstadoTermico = Alerta si la temperatura pasa de 30 °C; si no, Normal |
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.lecturas` · **Escribe:** `<catalogo>.plata.lecturas` y el checkpoint `plata_lecturas`
# MAGIC
# MAGIC Las conversiones usan `try_cast`: serverless trabaja en modo ANSI y un CAST de texto vacío haría fallar el micro-batch.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints").strip()

tabla_bronce = f"{catalogo}.bronce.lecturas"
tabla_plata = f"{catalogo}.plata.lecturas"
ruta_checkpoint = f"/Volumes/{catalogo}/bronce/{volumen_checkpoints}/plata_lecturas"

TEMPERATURA_MINIMA = -40.0
TEMPERATURA_MAXIMA = 80.0
UMBRAL_ALERTA = 30.0

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reglas de calidad

# COMMAND ----------

def transformar(df):
    limpio = df.select(
        F.regexp_replace(F.col("lectura_id"), r"\s+", "").alias("LecturaId"),
        F.lower(F.regexp_replace(F.col("dispositivo_id"), r"\s+", "")).alias("DispositivoId"),
        F.expr("try_cast(trim(fecha_lectura) AS TIMESTAMP)").alias("FechaLectura"),
        F.expr("try_cast(trim(temperatura) AS DOUBLE)").alias("Temperatura"),
        F.expr("try_cast(trim(humedad) AS DOUBLE)").alias("Humedad"),
        F.col("_archivo").alias("ArchivoOrigen"),
        F.col("_fecha_ingesta").alias("FechaIngestaBronce"),
    )

    validas = limpio.filter(
        (F.col("LecturaId") != "")
        & (F.col("DispositivoId") != "")
        & F.col("FechaLectura").isNotNull()
        & F.col("Temperatura").between(TEMPERATURA_MINIMA, TEMPERATURA_MAXIMA)
    )

    una_por_lectura = (
        validas
        .withColumn("_fila", F.row_number().over(
            Window.partitionBy("LecturaId").orderBy("FechaIngestaBronce", "ArchivoOrigen")))
        .filter("_fila = 1")
        .drop("_fila")
    )

    return (
        una_por_lectura
        .withColumn("EstadoTermico",
                    F.when(F.col("Temperatura") > UMBRAL_ALERTA, "Alerta").otherwise("Normal"))
        .withColumn("FechaProcesamiento", F.current_timestamp())
        .select("LecturaId", "DispositivoId", "FechaLectura", "Temperatura", "Humedad",
                "EstadoTermico", "ArchivoOrigen", "FechaIngestaBronce", "FechaProcesamiento")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### micro-batch
# MAGIC Dentro de `foreachBatch` se usa `df.sparkSession` - la sesión del lote -, no spark: en serverless es la forma correcta.

# COMMAND ----------

def procesar_microbatch(df_batch, batch_id):
    transformar(df_batch).createOrReplaceTempView("microbatch_lecturas")
    df_batch.sparkSession.sql(f"""
        MERGE INTO {tabla_plata} AS destino
        USING microbatch_lecturas AS origen
        ON destino.LecturaId = origen.LecturaId
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ejecutar el stream

# COMMAND ----------

filas_antes = spark.table(tabla_plata).count()

(
    spark.readStream
    .table(tabla_bronce)
    .writeStream
    .foreachBatch(procesar_microbatch)
    .option("checkpointLocation", ruta_checkpoint)
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)

filas_despues = spark.table(tabla_plata).count()
print(f"Lecturas insertadas: {filas_despues - filas_antes}")  
print(f"Total en plata: {filas_despues}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revisión

# COMMAND ----------

display(spark.sql(f"""
  SELECT DispositivoId, count(*) AS Lecturas, count_if(EstadoTermico = 'Alerta') AS LecturasAlerta
  FROM {tabla_plata}
  GROUP BY DispositivoId
  ORDER BY DispositivoId
"""))
