# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 0 · Configuración del producto Comercial
# MAGIC
# MAGIC Se crean los objetos de Unity Catalog del producto Comercial. Es idempotente (`IF NOT EXISTS`): se puede ejecutar varias veces sin perder datos.
# MAGIC
# MAGIC **Lee** solo los widgets `catalogo` y `volumen`.
# MAGIC
# MAGIC **Escribe** catálogo, schemas `landing`, `bronce`, `plata` y `oro`; volumen `landing.<volumen>` con las carpetas `clientes/`, `productos/` y `ventas/`; tablas de plata con esquema explícito.
# MAGIC
# MAGIC Se **ejecuta una vez**, a mano, antes del primer run de `Job_Comercial`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen = dbutils.widgets.get("volumen").strip()
ruta_volumen = f"/Volumes/{catalogo}/landing/{volumen}"

print(f"catalogo = {catalogo}")
print(f"volumen = {volumen}") 
print(f"ruta_volumen = {ruta_volumen}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Catálogos, schemas, volumen y carpetas

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Comercial (batch)'")

schemas = {
    "landing": "Volumen con los CSV",
    "bronce": "El dato como llega, con _archivo y _fecha_ingesta",
    "plata": "Datos limpios, sin duplicados y con historial SCD2",
    "oro": "Métricas de negocio calculadas desde plata",
}
for schema, comentario in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen} COMMENT 'CSV diarios de clientes, productos y ventas'")

for carpeta in ["clientes", "productos", "ventas"]:
    dbutils.fs.mkdirs(f"{ruta_volumen}/{carpeta}/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tablas en silver

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clientes

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.clientes (
  ClienteId STRING NOT NULL COMMENT 'Llave de negocio del cliente',
  Nombre STRING COMMENT 'Nombre completo, sin espacios de más y en formato título',
  Email STRING COMMENT 'Correo en minúscula; NULL si no es válido (sin @)',
  Ciudad STRING COMMENT 'Ciudad del cliente en formato título',
  Segmento STRING COMMENT 'Segmento comercial: Retail, Pyme o Corporativo',
  FechaInicio TIMESTAMP NOT NULL COMMENT 'fecha_actualizacion de la fila que creó esta versión',
  FechaFin TIMESTAMP COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual BOOLEAN NOT NULL COMMENT 'true solo en la versión vigente',
  ArchivoOrigen STRING COMMENT 'Archivo CSV del que salió la versión',
  FechaProceso TIMESTAMP COMMENT 'Momento en que plata escribió o cerró la versión'
)
COMMENT 'Clientes con historial SCD tipo 2'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Productos

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.productos (
  ProductoId STRING NOT NULL COMMENT 'Llave de negocio del producto ',
  Nombre STRING COMMENT 'Nombre del producto',
  Categoria STRING COMMENT 'Categoría del producto',
  Precio DECIMAL(12,2) NOT NULL COMMENT 'Precio unitario en pesos',
  FechaInicio TIMESTAMP NOT NULL COMMENT 'fecha_actualizacion de la fila que creó esta versión',
  FechaFin TIMESTAMP COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual BOOLEAN NOT NULL COMMENT 'true solo en la versión vigente',
  ArchivoOrigen STRING COMMENT 'Archivo CSV del que salió la versión',
  FechaProceso TIMESTAMP COMMENT 'Momento en que plata escribió o cerró la versión'
)
COMMENT 'Productos con historial SCD tipo 2'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ventas

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.ventas (
  VentaId STRING NOT NULL COMMENT 'Llave de negocio de la venta',
  FechaVenta TIMESTAMP NOT NULL COMMENT 'Fecha y hora de la venta',
  Fecha DATE NOT NULL COMMENT 'Día de la venta',
  ClienteId STRING NOT NULL COMMENT 'Cliente que compra',
  ProductoId STRING NOT NULL COMMENT 'Producto vendido',
  Cantidad INT NOT NULL COMMENT 'Unidades vendidas',
  PrecioUnitario DECIMAL(12,2) NOT NULL COMMENT 'Precio del producto vigente en la fecha de la venta',
  Monto DECIMAL(18,2) NOT NULL COMMENT 'Cantidad * PrecioUnitario',
  ArchivoOrigen STRING COMMENT 'Archivo CSV del que salió la venta',
  FechaProceso TIMESTAMP COMMENT 'Momento en que plata insertó la venta'
)
COMMENT 'Ventas limpias, sin duplicados y unidas a la versión vigente de cliente y producto'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bitácora

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.control_procesamiento (
  Tabla STRING NOT NULL COMMENT 'Tabla de plata procesada: clientes, productos o ventas',
  FechaArchivo DATE NOT NULL COMMENT 'Día del archivo procesado (AAAAMMDD del nombre); es la marca de agua',
  FilasLeidas BIGINT COMMENT 'Filas de bronce de ese día',
  FilasDescartadas BIGINT COMMENT 'Filas que no cumplen las reglas de calidad',
  FilasDuplicadas BIGINT COMMENT 'Filas repetidas en el día o ya presentes en plata (reenvíos)',
  FilasEscritas BIGINT COMMENT 'Versiones nuevas (SCD2) o ventas insertadas',
  FechaProceso TIMESTAMP COMMENT 'Momento del procesamiento'
)
COMMENT 'Bitácora de plata: un registro por tabla y día procesado'
""")

display(spark.sql(f"SHOW TABLES IN {catalogo}.plata"))