# Databricks notebook source
# MAGIC %md
# MAGIC # 2.3 - Plata Ventas
# MAGIC
# MAGIC Limpia las ventas de bronce, las une con la versión vigente en la fecha de la venta del cliente y del producto, calcula `Monto = Cantidad * PrecioUnitario` e inserta con MERGE... WHEN NOT MATCHED `VentaId`. Procesa los días pendientes en orden.
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.ventas`, `<catalogo>.plata.clientes`, `<catalogo>.plata.productos`, `<catalogo>.plata.control_procesamiento`
# MAGIC
# MAGIC **Escribe:** `<catalogo>.plata.ventas` y `<catalogo>.plata.control_procesamiento`
# MAGIC
# MAGIC **Reglas:** 
# MAGIC - trim 
# MAGIC - fecha_venta a TIMESTAMP 
# MAGIC - cantidad a INT. 
# MAGIC - Se descartan cantidad ≤ 0 y ventas cuyo cliente o producto no existan en plata en la fecha de la venta. 
# MAGIC - Una venta que ya está en plata no se vuelve a insertar (reenvío).

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros y Variables

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

TABLA_BRONCE = f"{catalogo}.bronce.ventas"
TABLA_PLATA = f"{catalogo}.plata.ventas"
TABLA_CLIENTES = f"{catalogo}.plata.clientes"
TABLA_PRODUCTOS = f"{catalogo}.plata.productos"
TABLA_CONTROL = f"{catalogo}.plata.control_procesamiento"

ENTIDAD = "ventas"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Días Pendientes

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
# MAGIC ### Limpieza, una por venta y join con la versión vigente
# MAGIC
# MAGIC El tercer `LEFT JOIN` contra la propia `plata.ventas` marca con `YaEnPlata` los reenvios

# COMMAND ----------

def preparar_dia(fecha_archivo):
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW ventas_limpias AS
        SELECT
            nullif(trim(venta_id), '') as VentaId,
            try_cast(trim(fecha_venta) as TIMESTAMP) AS FechaVenta,
            nullif(trim(cliente_id), '') AS ClienteId,
            nullif(trim(producto_id), '') AS ProductoId,
            try_cast(trim(cantidad) as INT) AS Cantidad,
            _archivo AS ArchivoOrigen
        FROM {TABLA_BRONCE}
        WHERE {FECHA_ARCHIVO} = DATE'{fecha_archivo}'
    """)

    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW ventas_unicas AS
        SELECt * EXCEPT(rn)
        FROM (
            SELECT
                *,
                row_number() OVER (PARTITION BY VentaId ORDER BY FechaVenta DESC) AS rn
            FROM ventas_limpias
            WHERE VentaId IS NOT NULL
        )
        WHERE rn = 1
    """)

    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW ventas_evaluadas AS
        SELECT
            v.*,
            p.Precio as PrecioUnitario,
            c.ClienteId IS NOT NULL AND p.ProductoId IS NOT NULL AND v.FechaVenta IS NOT NULL AND COALESCE(v.Cantidad, 0) > 0 AS EsValida,
            x.VentaId IS NOT NULL AS YaEnPlata
        FROM ventas_unicas v
        LEFT JOIN {TABLA_CLIENTES} c ON c.ClienteId = v.ClienteId and c.FechaInicio <= v.FechaVenta AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
        LEFT JOIN {TABLA_PRODUCTOS} p ON p.ProductoId = v.ProductoId AND p.FechaInicio <= v.FechaVenta AND (P.FechaFin IS NULL OR v.FechaVenta < p.FechaFin)
        LEFT JOIN (SELECT VentaId FROM {TABLA_PLATA}) x ON x.VentaId = v.VentaId
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conteos y Merge
# MAGIC
# MAGIC Las vistas temporales no guardan datos, se recalculan cada vez que se consultan

# COMMAND ----------

def contar_dia():
    return spark.sql("""
        SELECT
          (SELECT count(*) FROM ventas_limpias) AS leidas,
          (SELECT count(*) FROM ventas_limpias WHERE VentaId IS NULL)
            + (SELECT count_if(NOT EsValida) FROM ventas_evaluadas) AS descartadas,
          (SELECT count(*) FROM ventas_limpias WHERE VentaId IS NOT NULL) - (SELECT count(*) FROM ventas_unicas)
            + (SELECT count_if(EsValida AND YaEnPlata) FROM ventas_evaluadas) AS duplicadas
    """).collect()[0].asDict()


def merge_ventas():
    antes = spark.table(TABLA_PLATA).count()
    spark.sql(f"""
        MERGE INTO {TABLA_PLATA} t
        USING (
          SELECT VentaId, FechaVenta, to_date(FechaVenta) AS Fecha, ClienteId, ProductoId, Cantidad,
                 PrecioUnitario, CAST(Cantidad * PrecioUnitario AS DECIMAL(18,2)) AS Monto, ArchivoOrigen
          FROM ventas_evaluadas
          WHERE EsValida
        ) s
        ON t.VentaId = s.VentaId
        WHEN NOT MATCHED THEN INSERT
          (VentaId, FechaVenta, Fecha, ClienteId, ProductoId, Cantidad, PrecioUnitario, Monto, ArchivoOrigen, FechaProceso)
        VALUES
          (s.VentaId, s.FechaVenta, s.Fecha, s.ClienteId, s.ProductoId, s.Cantidad, s.PrecioUnitario, s.Monto, s.ArchivoOrigen, current_timestamp())
    """)
    return spark.table(TABLA_PLATA).count() - antes


def registrar_control(fecha_archivo, conteos, escritas):
    spark.sql(f"""
        INSERT INTO {TABLA_CONTROL}
        VALUES ('{ENTIDAD}', DATE'{fecha_archivo}', {conteos["leidas"]}, {conteos["descartadas"]},
                {conteos["duplicadas"]}, {escritas}, current_timestamp())
    """)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Procesar

# COMMAND ----------

for fecha_archivo in dias_pendientes:
    preparar_dia(fecha_archivo)
    conteos = contar_dia()
    insertadas = merge_ventas()
    registrar_control(fecha_archivo, conteos, insertadas)
    
    print(f"{fecha_archivo}: {insertadas} insertadas") 
    print(f"{conteos['descartadas']} descartadas") 
    print(f"{conteos['duplicadas']} duplicadas o reenvíos")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Revisión

# COMMAND ----------

display(spark.sql(f"""
  SELECT count(*) AS Ventas,
         sum(Monto) AS MontoTotal,
         (SELECT sum(FilasDescartadas) FROM {TABLA_CONTROL} WHERE Tabla = '{ENTIDAD}') AS Descartadas,
         (SELECT sum(FilasDuplicadas) FROM {TABLA_CONTROL} WHERE Tabla = '{ENTIDAD}') AS Duplicadas
  FROM {TABLA_PLATA}
"""))

# COMMAND ----------

display(spark.sql(f"SELECT VentaId, FechaVenta, ClienteId, ProductoId, Cantidad, PrecioUnitario, Monto FROM {TABLA_PLATA} WHERE VentaId IN ('V0104','V0202') ORDER BY VentaId"))
