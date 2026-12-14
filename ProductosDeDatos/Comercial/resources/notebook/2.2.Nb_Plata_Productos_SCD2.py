# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 2.2 · Plata Productos - SCD tipo 2
# MAGIC
# MAGIC Limpia los productos de bronce, deja una fila por producto y día, y mantiene el historial SCD2 con un MERGE por día (patrón de fuente duplicada). Procesa los días pendientes en orden.
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.productos` y `<catalogo>.plata.control_procesamiento` (marca de agua)
# MAGIC
# MAGIC **Escribe:** `<catalogo>.plata.productos` y `<catalogo>.plata.control_procesamiento`
# MAGIC
# MAGIC **Reglas:** 
# MAGIC - trim 
# MAGIC - initcap en nombre 
# MAGIC - categoría y marca 
# MAGIC - precio a DECIMAL(12,2). 
# MAGIC - Se descartan filas sin producto_id o con precio ≤ 0. 
# MAGIC - En un mismo día gana la fila más reciente. 
# MAGIC - Cuando llega marca (día 6) pasa de NULL a tener dato: es un cambio y crea versión.
# MAGIC
# MAGIC **Schema evolution:** si bronce ya trae `marca` y plata no tiene `Marca`, se agrega con ALTER TABLE … ADD COLUMNS antes del MERGE.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

TABLA_BRONCE = f"{catalogo}.bronce.productos"
TABLA_PLATA = f"{catalogo}.plata.productos"
TABLA_CONTROL = f"{catalogo}.plata.control_procesamiento"
ENTIDAD = "productos"
LLAVE = "ProductoId"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Schema evolution de `Marca`

# COMMAND ----------

bronce_tiene_marca = "marca" in [c.lower() for c in spark.table(TABLA_BRONCE).columns]
plata_tiene_marca = "Marca" in spark.table(TABLA_PLATA).columns

if bronce_tiene_marca and not plata_tiene_marca:
    spark.sql(f"""
        ALTER TABLE {TABLA_PLATA}
        ADD COLUMNS (Marca STRING COMMENT 'Marca del producto en formato título; NULL antes del día 6')
    """)
    plata_tiene_marca = True
    print("Columna Marca agregada a plata.productos")

ATRIBUTOS = ["Nombre", "Categoria", "Precio"] + (["Marca"] if plata_tiene_marca else [])
expr_marca = "initcap(nullif(trim(marca), ''))" if bronce_tiene_marca else "CAST(NULL AS STRING)"
print(f"Atributos comparados: {ATRIBUTOS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Días pendientes

# COMMAND ----------

FECHA_ARCHIVO = "to_date(regexp_extract(_archivo, '([0-9]{8})', 1), 'yyyyMMdd')"

marca_agua = spark.sql(
    f"SELECT max(FechaArchivo) FROM {TABLA_CONTROL} WHERE Tabla = '{ENTIDAD}'"
).collect()[0][0]

filtro_marca = f"AND {FECHA_ARCHIVO} > DATE'{marca_agua}'" if marca_agua else ""
dias_pendientes = [
    fila[0]
    for fila in spark.sql(f"""
        SELECT DISTINCT {FECHA_ARCHIVO} AS FechaArchivo
        FROM {TABLA_BRONCE}
        WHERE {FECHA_ARCHIVO} IS NOT NULL {filtro_marca}
        ORDER BY FechaArchivo
    """).collect()
]
print(f"Marca de agua: {marca_agua}")
print(f"Días pendientes: {[str(d) for d in dias_pendientes]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza, validación y una fila por producto

# COMMAND ----------

def limpiar_dia(fecha_archivo):
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW productos_limpios AS
        SELECT
          nullif(trim(producto_id), '') AS ProductoId,
          initcap(nullif(trim(nombre), '')) AS Nombre,
          initcap(nullif(trim(categoria), '')) AS Categoria,
          try_cast(trim(precio) AS DECIMAL(12,2)) AS Precio,
          {expr_marca} AS Marca,
          try_cast(trim(fecha_actualizacion) AS TIMESTAMP) AS FechaInicio,
          _archivo AS ArchivoOrigen
        FROM {TABLA_BRONCE}
        WHERE {FECHA_ARCHIVO} = DATE'{fecha_archivo}'
    """)
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW productos_validos AS
        SELECT * FROM productos_limpios
        WHERE ProductoId IS NOT NULL AND Precio > 0 AND FechaInicio IS NOT NULL
    """)
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW productos_dia AS
        SELECT * EXCEPT (rn)
        FROM (
          SELECT *, row_number() OVER (PARTITION BY ProductoId ORDER BY FechaInicio DESC) AS rn
          FROM productos_validos
        )
        WHERE rn = 1
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge SCD2

# COMMAND ----------

def condicion_cambio(alias):
    return " OR ".join(f"NOT ({alias}.{c} <=> t.{c})" for c in ATRIBUTOS)


def merge_scd2():
    columnas = [LLAVE, *ATRIBUTOS, "FechaInicio", "ArchivoOrigen"]
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW productos_staging AS
        SELECT s.{LLAVE} AS MergeKey, s.* FROM productos_dia s
        UNION ALL
        SELECT NULL AS MergeKey, s.*
        FROM productos_dia s
        JOIN {TABLA_PLATA} t ON t.{LLAVE} = s.{LLAVE} AND t.EsActual
        WHERE ({condicion_cambio('s')}) AND s.FechaInicio > t.FechaInicio
    """)
    antes = spark.table(TABLA_PLATA).count()
    spark.sql(f"""
        MERGE INTO {TABLA_PLATA} t
        USING productos_staging u
        ON t.{LLAVE} = u.MergeKey AND t.EsActual
        WHEN MATCHED AND ({condicion_cambio('u')}) AND u.FechaInicio > t.FechaInicio THEN UPDATE SET
          t.FechaFin = u.FechaInicio,
          t.EsActual = false,
          t.FechaProceso = current_timestamp()
        WHEN NOT MATCHED THEN INSERT ({", ".join(columnas)}, FechaFin, EsActual, FechaProceso)
        VALUES ({", ".join("u." + c for c in columnas)}, NULL, true, current_timestamp())
    """)
    return spark.table(TABLA_PLATA).count() - antes

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bitácora

# COMMAND ----------

def registrar_control(fecha_archivo, escritas):
    spark.sql(f"""
        INSERT INTO {TABLA_CONTROL}
        SELECT '{ENTIDAD}', DATE'{fecha_archivo}',
               (SELECT count(*) FROM productos_limpios),
               (SELECT count(*) FROM productos_limpios) - (SELECT count(*) FROM productos_validos),
               (SELECT count(*) FROM productos_validos) - (SELECT count(*) FROM productos_dia),
               {escritas},
               current_timestamp()
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Procesar

# COMMAND ----------

for fecha_archivo in dias_pendientes:
    limpiar_dia(fecha_archivo)
    versiones = merge_scd2()
    registrar_control(fecha_archivo, versiones)
    print(f"{fecha_archivo}: {versiones} versiones nuevas")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revisión

# COMMAND ----------

display(spark.sql(f"""
  SELECT count(*) AS Versiones,
         count_if(EsActual) AS Vigentes,
         (SELECT sum(FilasDescartadas) FROM {TABLA_CONTROL} WHERE Tabla = '{ENTIDAD}') AS Descartadas
  FROM {TABLA_PLATA}
"""))

# COMMAND ----------

display(spark.sql(f"SELECT ProductoId, Nombre, Precio, FechaInicio, FechaFin, EsActual FROM {TABLA_PLATA} WHERE ProductoId IN ('P001','P002','P008') ORDER BY ProductoId, FechaInicio"))