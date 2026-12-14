# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 2.1 · Plata Clientes - SCD
# MAGIC
# MAGIC Limpia los clientes de bronce, deja una fila por cliente y día, y mantiene el historial SCD2 con un MERGE por día (patrón de fuente duplicada). Procesa los días pendientes en orden.
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.clientes` y `<catalogo>.plata.control_procesamiento` (marca de agua)
# MAGIC
# MAGIC **Escribe:** `<catalogo>.plata.clientes` y `<catalogo>.plata.control_procesamiento`
# MAGIC
# MAGIC **Reglas:** 
# MAGIC - trim a todo 
# MAGIC - initcap en nombre, ciudad y segmento 
# MAGIC - email en minúscula y NULL si no tiene @. 
# MAGIC - Se descartan filas sin cliente_id. 
# MAGIC - En un mismo día gana la fila con la fecha_actualizacion más reciente. 
# MAGIC - Un cambio es cualquier atributo distinto comparando con <=> 
# MAGIC - una fila sin cambios no crea versión.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

TABLA_BRONCE = f"{catalogo}.bronce.clientes"
TABLA_PLATA = f"{catalogo}.plata.clientes"
TABLA_CONTROL = f"{catalogo}.plata.control_procesamiento"
ENTIDAD = "clientes"
LLAVE = "ClienteId"
ATRIBUTOS = ["Nombre", "Email", "Ciudad", "Segmento"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dias pendientes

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
print(f"días pendientes: {[str(d) for d in dias_pendientes]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza y fila por cliente

# COMMAND ----------

def limpiar_dia(fecha_archivo):
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW clientes_limpios AS
        SELECT
          nullif(trim(cliente_id), '') AS ClienteId,
          initcap(nullif(trim(nombre), '')) AS Nombre,
          CASE WHEN trim(email) LIKE '%@%' THEN lower(trim(email)) END AS Email,
          initcap(nullif(trim(ciudad), '')) AS Ciudad,
          initcap(nullif(trim(segmento), '')) AS Segmento,
          try_cast(trim(fecha_actualizacion) AS TIMESTAMP) AS FechaInicio,
          _archivo AS ArchivoOrigen
        FROM {TABLA_BRONCE}
        WHERE {FECHA_ARCHIVO} = DATE'{fecha_archivo}'
    """)
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW clientes_dia AS
        SELECT * EXCEPT (rn)
        FROM (
          SELECT *, row_number() OVER (PARTITION BY ClienteId ORDER BY FechaInicio DESC) AS rn
          FROM clientes_limpios
          WHERE ClienteId IS NOT NULL AND FechaInicio IS NOT NULL
        )
        WHERE rn = 1
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge SCD2

# COMMAND ----------

def condicion_cambio(alias):
    """Hay cambio si algún atributo es distinto (con <=>, NULL -> valor también cuenta)."""
    return " OR ".join(f"NOT ({alias}.{c} <=> t.{c})" for c in ATRIBUTOS)


def merge_scd2():
    columnas = [LLAVE, *ATRIBUTOS, "FechaInicio", "ArchivoOrigen"]
    # Fuente duplicada: todas las filas con su llave + las que cambian otra vez con llave NULL
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW clientes_staging AS
        SELECT s.{LLAVE} AS MergeKey, s.* FROM clientes_dia s
        UNION ALL
        SELECT NULL AS MergeKey, s.*
        FROM clientes_dia s
        JOIN {TABLA_PLATA} t ON t.{LLAVE} = s.{LLAVE} AND t.EsActual
        WHERE ({condicion_cambio('s')}) AND s.FechaInicio > t.FechaInicio
    """)
    antes = spark.table(TABLA_PLATA).count()
    spark.sql(f"""
        MERGE INTO {TABLA_PLATA} t
        USING clientes_staging u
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
# MAGIC ### Bitacora

# COMMAND ----------

def registrar_control(fecha_archivo, escritas):
    spark.sql(f"""
        INSERT INTO {TABLA_CONTROL}
        SELECT '{ENTIDAD}', DATE'{fecha_archivo}',
               (SELECT count(*) FROM clientes_limpios),
               (SELECT count(*) FROM clientes_limpios WHERE ClienteId IS NULL OR FechaInicio IS NULL),
               (SELECT count(*) FROM clientes_limpios WHERE ClienteId IS NOT NULL AND FechaInicio IS NOT NULL)
                 - (SELECT count(*) FROM clientes_dia),
               {escritas},
               current_timestamp()
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Procesa los días pendientes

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

display(spark.sql(f"SELECT ClienteId, Ciudad, FechaInicio, FechaFin, EsActual FROM {TABLA_PLATA} WHERE ClienteId IN ('C004','C006') ORDER BY ClienteId, FechaInicio"))