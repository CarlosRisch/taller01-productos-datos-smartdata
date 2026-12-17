# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 0 · Configuración del producto Telemetría
# MAGIC
# MAGIC Crea los objetos de Unity Catalog del producto real time. Es idempotente (`IF NOT EXISTS`).
# MAGIC
# MAGIC **Lee:** nada, solo los widgets `catalogo`, `volumen_eventos` y `volumen_checkpoints`.
# MAGIC
# MAGIC **Escribe:** catálogo, schemas `landing`, `bronce`, `plata` y `oro`; volumen de llegada `landing.<volumen_eventos>`; volumen de checkpoints `bronce.<volumen_checkpoints>`; tabla `plata.lecturas` con esquema explícito.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen_eventos", "eventos", "Volumen de llegada")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen_eventos = dbutils.widgets.get("volumen_eventos").strip()
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints").strip()

print(f"Catalogo = {catalogo}")
print(f"Eventos = {volumen_eventos}")
print(f"Checkpoints = {volumen_checkpoints}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Catálogo, schemas y volúmenes
# MAGIC `Son dos volúmenes:` uno para los archivos que llegan y otro para los checkpoints.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Telemetría, lecturas de sensores'")

schemas = {
    "landing": "Volumen donde llegan los CSV de los sensores",
    "bronce": "El dato como llega, con columnas de control y checkpoints",
    "plata": "Lecturas limpias, válidas y sin duplicados",
    "oro": "Métricas por dispositivo con funciones de ventana",
}
for schema, comentario in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen_eventos} COMMENT 'Llegada de archivos lecturas_NNN.csv; lo vigila el trigger del job'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronce.{volumen_checkpoints} COMMENT 'Checkpoints de Structured Streaming'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tabla de plata

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.lecturas (
  LecturaId STRING NOT NULL COMMENT 'Llave de negocio: identificador único de la lectura',
  DispositivoId STRING NOT NULL COMMENT 'Sensor en minúscula y sin espacios (ej. sensor-01)',
  FechaLectura TIMESTAMP NOT NULL COMMENT 'Fecha y hora en que el sensor tomó la lectura',
  Temperatura DOUBLE NOT NULL COMMENT 'Temperatura en °C, validada entre -40 y 80',
  Humedad DOUBLE COMMENT 'Humedad relativa en porcentaje',
  EstadoTermico STRING NOT NULL COMMENT 'Alerta si la temperatura pasa de 30 °C; Normal en otro caso',
  ArchivoOrigen STRING COMMENT 'Archivo CSV del que llegó la lectura',
  FechaIngestaBronce TIMESTAMP COMMENT 'Momento en que la lectura entró a bronce',
  FechaProcesamiento TIMESTAMP COMMENT 'Momento en que la lectura se insertó en plata'
)
COMMENT 'Lecturas únicas por LecturaId y válidas, con su estado térmico'
""")

display(spark.sql(f"SHOW VOLUMES IN {catalogo}.landing"))
display(spark.sql(f"SHOW VOLUMES IN {catalogo}.bronce"))
