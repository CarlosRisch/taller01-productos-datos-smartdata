# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 1 · Bronce Comercial (COPY INTO)
# MAGIC
# MAGIC **Qué hace:** carga los CSV nuevos del volumen a bronce con `COPY INTO`. Guarda el dato como llega (nombres originales, todo como texto) y agrega `_archivo` y `_fecha_ingesta`.
# MAGIC
# MAGIC **Lee:** `/Volumes/<catalogo>/landing/<volumen>/{clientes,productos,ventas}/*.csv`
# MAGIC
# MAGIC **Escribe:** `<catalogo>.bronce.clientes`, `<catalogo>.bronce.productos`, `<catalogo>.bronce.ventas`
# MAGIC
# MAGIC **Idempotencia:** `COPY INTO` recuerda los archivos que ya cargó; una segunda ejecución sin archivos nuevos no carga nada.
# MAGIC
# MAGIC **Schema evolution:** desde el día 6 los productos traen `marca`. `mergeSchema` la agrega a bronce sin fallar; las filas anteriores quedan con `marca` en NULL.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen = dbutils.widgets.get("volumen").strip()
ruta_volumen = f"/Volumes/{catalogo}/landing/{volumen}"

ENTIDADES = ["clientes", "productos", "ventas"]

# COMMAND ----------

# MAGIC %md
# MAGIC `COPY INTO` 
# MAGIC - `CREATE TABLE IF NOT EXISTS` **sin columnas** crear una tabla vacía, el primer `COPY INTO` define las columnas a partir del CSV
# MAGIC - `_metadata.file_name` es una columna oculta que Spark da al leer archivos: el nombre del CSV.
# MAGIC - `PATTERN` solo toma archivos con el nombre esperado. `inferSchema = false` deja todo como texto: bronce nunca rechaza una fila por tipo, eso lo valida plata.
# MAGIC - `mergeSchema` va dos veces, en `FORMAT_OPTIONS` (al leer los CSV) y en `COPY_OPTIONS` (al escribir en la tabla)
# MAGIC - la función `archivos_en_bronce` compara antes y despues para saber cuantos archivos nuevos entraron

# COMMAND ----------

def archivos_en_bronce(tabla):
    """Nombres de archivos que ya estan en la tabla (vacio si aun no tiene columnas)"""
    if "_archivo" not in spark.table(tabla).columns:
       return set()
    return {fila[0] for fila in spark.sql(f"SELECT DISTINCT _archivo FROM {tabla}").collect()} 

resumen = []
for entidad in ENTIDADES:
    tabla = f"{catalogo}.bronce.{entidad}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tabla} COMMENT 'Bronce: {entidad} tal como llegan, con _archivo y _fecha_ingesta'")
    antes = archivos_en_bronce(tabla)

    resultado = spark.sql(f"""
        COPY INTO {tabla}
        FROM (
            SELECT *,
                _metadata.file_name AS _archivo,
                current_timestamp() AS _fecha_ingesta
            FROM '{ruta_volumen}/{entidad}'
        )
        FILEFORMAT = CSV
        PATTERN = '{entidad}_*.csv'
        FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false', 'mergeSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
    """).collect()[0].asDict()

    nuevos = sorted(archivos_en_bronce(tabla) - antes)
    resumen.append((entidad, len(nuevos), int(resultado.get("num_inserted_rows", 0)), ",".join(nuevos)))

display(spark.createDataFrame(resumen, "Entidad STRING, ArchivosNuevos INT, FilasInsertadas BIGINT, Archivos STRING"))


# COMMAND ----------

# MAGIC %md
# MAGIC ### Archivos que llegaron

# COMMAND ----------

archivos_cargados = sum(fila[1] for fila in resumen)
dbutils.jobs.taskValues.set(key="archivos_cargados", value=archivos_cargados)
print(f"Archivos nuevos cargados en bronce: {archivos_cargados}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revisión

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'clientes' AS Tabla, COUNT(1) AS Filas, COUNT(DISTINCT _archivo) AS Archivos FROM {catalogo}.bronce.clientes
    UNION ALL
    SELECT 'productos', COUNT(1), COUNT(DISTINCT _archivo) FROM {catalogo}.bronce.productos
    UNION ALL
    SELECT 'ventas', COUNT(1), COUNT(DISTINCT _archivo) FROM {catalogo}.bronce.ventas
"""))