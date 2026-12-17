# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 3 · Oro Telemetría (funciones de ventana)
# MAGIC
# MAGIC Recalcula desde plata las tres tablas de oro con CREATE OR REPLACE TABLE … AS SELECT (idempotente) y agrega COMMENT a cada columna.
# MAGIC
# MAGIC **Lee:** `<catalogo>.plata.lecturas` · **Escribe:** `<catalogo>.oro.ultima_lectura_dispositivo`, `oro.tendencia_lecturas`, `oro.resumen_10_minutos`
# MAGIC
# MAGIC | Tabla | Técnica |
# MAGIC |---|---|
# MAGIC | ultima_lectura_dispositivo | ROW_NUMBER() … QUALIFY … = 1 |
# MAGIC | tendencia_lecturas | LAG y AVG(...) OVER (… ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) |
# MAGIC | resumen_10_minutos | GROUP BY DispositivoId, window(FechaLectura, '10 minutes') |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros y función de comentarios

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

plata = f"{catalogo}.plata.lecturas"
oro = f"{catalogo}.oro"


def documentar_columnas(tabla, comentarios):
    """CREATE OR REPLACE … AS SELECT no admite COMMENT por columna: se agregan después."""
    for columna, comentario in comentarios.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {columna} COMMENT '{comentario}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Última lectura por sensor

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.ultima_lectura_dispositivo
COMMENT 'Lectura más reciente de cada sensor'
AS
SELECT DispositivoId, LecturaId, FechaLectura, Temperatura, Humedad, EstadoTermico
FROM {plata}
QUALIFY ROW_NUMBER() OVER (PARTITION BY DispositivoId ORDER BY FechaLectura DESC, LecturaId DESC) = 1
""")

documentar_columnas(f"{oro}.ultima_lectura_dispositivo", {
    "DispositivoId": "Sensor (una fila por sensor)",
    "LecturaId": "Identificador de la lectura más reciente del sensor",
    "FechaLectura": "Fecha y hora de la lectura más reciente",
    "Temperatura": "Temperatura en °C de la lectura más reciente",
    "Humedad": "Humedad relativa en % de la lectura más reciente",
    "EstadoTermico": "Alerta si la temperatura pasa de 30 °C; Normal en otro caso",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tendencia por lectura

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.tendencia_lecturas
COMMENT 'Por lectura, temperatura anterior, cambio y media móvil de 4 lecturas del mismo sensor'
AS
SELECT
  DispositivoId,
  LecturaId,
  FechaLectura,
  Temperatura,
  LAG(Temperatura) OVER w_sensor                          AS TemperaturaAnterior,
  ROUND(Temperatura - LAG(Temperatura) OVER w_sensor, 2) AS CambioTemperatura,
  ROUND(AVG(Temperatura) OVER (
          PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId
          ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 2)  AS MediaMovil4,
  EstadoTermico
FROM {plata}
WINDOW w_sensor AS (PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId)
""")

documentar_columnas(f"{oro}.tendencia_lecturas", {
    "DispositivoId": "Sensor que emitió la lectura",
    "LecturaId": "Identificador de la lectura",
    "FechaLectura": "Fecha y hora de la lectura",
    "Temperatura": "Temperatura en °C",
    "TemperaturaAnterior": "Temperatura de la lectura anterior del mismo sensor, NULL en la primera",
    "CambioTemperatura": "Temperatura menos TemperaturaAnterior en °C",
    "MediaMovil4": "Promedio de las últimas 4 lecturas del sensor",
    "EstadoTermico": "Alerta si la temperatura pasa de 30 °Cm, Normal en otro caso",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen por bloques de 10 minutos

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.resumen_10_minutos
COMMENT 'Resumen por sensor y bloque de 10 minutos'
AS
SELECT
  DispositivoId,
  window.start AS InicioBloque,
  window.end AS FinBloque,
  COUNT(*) AS Lecturas,
  ROUND(AVG(Temperatura), 2) AS TemperaturaPromedio,
  MAX(Temperatura) AS TemperaturaMaxima,
  CAST(count_if(EstadoTermico = 'Alerta') AS INT) AS LecturasAlerta
FROM {plata}
GROUP BY DispositivoId, window(FechaLectura, '10 minutes')
""")

documentar_columnas(f"{oro}.resumen_10_minutos", {
    "DispositivoId": "Sensor",
    "InicioBloque": "Inicio del bloque de 10 minutos (incluido)",
    "FinBloque": "Fin del bloque de 10 minutos (excluido)",
    "Lecturas": "Lecturas válidas del sensor en el bloque",
    "TemperaturaPromedio": "Temperatura promedio en °C del bloque",
    "TemperaturaMaxima": "Temperatura máxima en °C del bloque",
    "LecturasAlerta": "Lecturas del bloque con temperatura mayor de 30 °C",
})

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación (sección 4.7)
# MAGIC Con los 10 archivos procesados, la columna `Ok` debe ser `true` en todas las filas.

# COMMAND ----------

display(spark.sql(f"""
WITH checks AS (
  SELECT 1 AS Orden, 'bronce.lecturas · filas' AS Chequeo, '200' AS Esperado,
         CAST((SELECT count(*) FROM {catalogo}.bronce.lecturas) AS STRING) AS Obtenido
  UNION ALL SELECT 2, 'plata.lecturas · lecturas únicas y válidas', '160',
         CAST((SELECT count(*) FROM {plata}) AS STRING)
  UNION ALL SELECT 3, 'plata.lecturas · descartadas (bronce - plata)', '40',
         CAST((SELECT count(*) FROM {catalogo}.bronce.lecturas) - (SELECT count(*) FROM {plata}) AS STRING)
  UNION ALL SELECT 4, 'plata.lecturas · sensores con 40 lecturas', '4',
         CAST((SELECT count(*) FROM (SELECT DispositivoId FROM {plata} GROUP BY DispositivoId HAVING count(*) = 40)) AS STRING)
  UNION ALL SELECT 5, 'Lecturas en Alerta (> 30 °C)', '65',
         CAST((SELECT count_if(EstadoTermico = 'Alerta') FROM {plata}) AS STRING)
  UNION ALL SELECT 6, 'oro.ultima_lectura_dispositivo · filas', '4',
         CAST((SELECT count(*) FROM {oro}.ultima_lectura_dispositivo) AS STRING)
)
SELECT Chequeo, Esperado, Obtenido, Esperado = Obtenido AS Ok FROM checks ORDER BY Orden
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revisión

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {oro}.ultima_lectura_dispositivo ORDER BY DispositivoId"))
display(spark.sql(f"SELECT * FROM {oro}.resumen_10_minutos ORDER BY InicioBloque, DispositivoId"))
