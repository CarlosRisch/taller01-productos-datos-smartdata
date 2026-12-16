# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 3 · Oro Comercial (métricas con funciones de ventana)
# MAGIC
# MAGIC Recalcula completas las cuatro tablas de oro desde plata con CREATE OR REPLACE TABLE … AS SELECT (idempotente) y pone COMMENT a la tabla y a cada columna. Al final muestra la validación de la sección 3.8.
# MAGIC
# MAGIC **Lee:** `<catalogo>.plata.ventas`, `<catalogo>.plata.clientes`, `<catalogo>.plata.productos`
# MAGIC
# MAGIC **Escribe:** `<catalogo>.oro.ventas_diarias`, `oro.ventas_por_ciudad`, `oro.ranking_productos`, `oro.clientes_top`
# MAGIC
# MAGIC | Tabla | Técnica |
# MAGIC |---|---|
# MAGIC | ventas_diarias | SUM(...) OVER (ORDER BY Fecha) |
# MAGIC | ventas_por_ciudad | join con la versión vigente del cliente · SUM(...) OVER () |
# MAGIC | ranking_productos | DENSE_RANK() OVER (ORDER BY Monto DESC) |
# MAGIC | clientes_top | ROW_NUMBER() OVER (PARTITION BY Ciudad ORDER BY Monto DESC) |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros, Variables y Función Auxiliar

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo").strip()

PLATA = f"{catalogo}.plata"
ORO = f"{catalogo}.oro"


def crear_tabla_oro(nombre, comentario, select_sql, columnas):
    tabla = f"{ORO}.{nombre}"
    spark.sql(f"CREATE OR REPLACE TABLE {tabla} COMMENT '{comentario}' AS {select_sql}")
    diferencia = set(spark.table(tabla).columns) ^ set(columnas)
    if diferencia:
        raise ValueError(f"{tabla}: columnas sin comentario o de más: {sorted(diferencia)}")
    for columna, texto in columnas.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {columna} COMMENT '{texto}'")
    print(f"{tabla}: {spark.table(tabla).count()} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ventas diarias

# COMMAND ----------

crear_tabla_oro(
    "ventas_diarias",
    "Ventas por día, número de ventas, unidades, monto, ticket promedio y monto acumulado",
    f"""
    SELECT
      Fecha, NumeroVentas, Unidades, MontoTotal,
      CAST(MontoTotal / NumeroVentas AS DECIMAL(18,2)) AS TicketPromedio,
      SUM(MontoTotal) OVER (ORDER BY Fecha ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS MontoAcumulado
    FROM (
      SELECT Fecha, count(*) AS NumeroVentas, CAST(sum(Cantidad) AS BIGINT) AS Unidades, sum(Monto) AS MontoTotal
      FROM {PLATA}.ventas
      GROUP BY Fecha
    )
    """,
    {
        "Fecha": "Día de la venta",
        "NumeroVentas": "Número de ventas del día",
        "Unidades": "Unidades vendidas en el día",
        "MontoTotal": "Monto vendido en el día (pesos)",
        "TicketPromedio": "MontoTotal / NumeroVentas",
        "MontoAcumulado": "Monto acumulado desde el primer día hasta esta fecha",
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ventas por ciudad

# COMMAND ----------

crear_tabla_oro(
    "ventas_por_ciudad",
    "Monto por ciudad del cliente en la fecha de la venta y su participación sobre el total",
    f"""
    SELECT
      Ciudad, NumeroVentas, Unidades, Monto,
      CAST(100 * Monto / SUM(Monto) OVER () AS DECIMAL(5,2)) AS ParticipacionPct,
      DENSE_RANK() OVER (ORDER BY Monto DESC) AS Puesto
    FROM (
      SELECT c.Ciudad, count(*) AS NumeroVentas, CAST(sum(v.Cantidad) AS BIGINT) AS Unidades, sum(v.Monto) AS Monto
      FROM {PLATA}.ventas v
      JOIN {PLATA}.clientes c
        ON c.ClienteId = v.ClienteId
       AND c.FechaInicio <= v.FechaVenta AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
      GROUP BY c.Ciudad
    )
    """,
    {
        "Ciudad": "Ciudad del cliente en la fecha de la venta",
        "NumeroVentas": "Número de ventas de clientes de la ciudad",
        "Unidades": "Unidades vendidas",
        "Monto": "Monto vendido (pesos)",
        "ParticipacionPct": "Porcentaje del monto total",
        "Puesto": "Puesto de la ciudad por monto (1 = la que más vende)",
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ranking Productos

# COMMAND ----------

crear_tabla_oro(
    "ranking_productos",
    "Unidades y monto por producto con su puesto (DENSE_RANK por monto)",
    f"""
    SELECT
      DENSE_RANK() OVER (ORDER BY r.Monto DESC) AS Puesto,
      r.ProductoId, p.Nombre, p.Categoria, r.NumeroVentas, r.Unidades, r.Monto
    FROM (
      SELECT ProductoId, count(*) AS NumeroVentas, CAST(sum(Cantidad) AS BIGINT) AS Unidades, sum(Monto) AS Monto
      FROM {PLATA}.ventas
      GROUP BY ProductoId
    ) r
    JOIN {PLATA}.productos p ON p.ProductoId = r.ProductoId AND p.EsActual
    """,
    {
        "Puesto": "Puesto por monto vendido (empates comparten puesto)",
        "ProductoId": "Llave de negocio del producto",
        "Nombre": "Nombre vigente del producto",
        "Categoria": "Categoría vigente del producto",
        "NumeroVentas": "Número de ventas del producto",
        "Unidades": "Unidades vendidas",
        "Monto": "Monto vendido (pesos, al precio vigente en cada venta)",
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clientes Top

# COMMAND ----------

crear_tabla_oro(
    "clientes_top",
    "Clientes vigentes con compras, monto y puesto dentro de su ciudad",
    f"""
    SELECT
      c.Ciudad,
      ROW_NUMBER() OVER (PARTITION BY c.Ciudad ORDER BY coalesce(v.Monto, 0) DESC, c.ClienteId) AS PuestoEnCiudad,
      c.ClienteId, c.Nombre, c.Segmento,
      coalesce(v.Compras, 0) AS Compras,
      coalesce(v.Unidades, 0) AS Unidades,
      coalesce(v.Monto, CAST(0 AS DECIMAL(28,2))) AS Monto
    FROM {PLATA}.clientes c
    LEFT JOIN (
      SELECT ClienteId, count(*) AS Compras, CAST(sum(Cantidad) AS BIGINT) AS Unidades, sum(Monto) AS Monto
      FROM {PLATA}.ventas
      GROUP BY ClienteId
    ) v ON v.ClienteId = c.ClienteId
    WHERE c.EsActual
    """,
    {
        "Ciudad": "Ciudad vigente del cliente",
        "PuestoEnCiudad": "Puesto del cliente dentro de su ciudad por monto",
        "ClienteId": "Llave de negocio del cliente",
        "Nombre": "Nombre vigente del cliente",
        "Segmento": "Segmento vigente del cliente",
        "Compras": "Número de compras",
        "Unidades": "Unidades compradas",
        "Monto": "Monto comprado (pesos)",
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validación (sección 3.8)
# MAGIC Con los 10 días cargados, la columna `Ok` debe ser `true` en todas las filas

# COMMAND ----------

display(spark.sql(f"""
WITH ctl AS (
  SELECT Tabla, sum(FilasDescartadas) AS Descartadas
  FROM {PLATA}.control_procesamiento GROUP BY Tabla
),
top3 AS (
  SELECT array_join(
           transform(slice(sort_array(collect_list(struct(Monto, Nombre)), false), 1, 3),
                     x -> concat(x.Nombre, ' (', CAST(CAST(x.Monto AS BIGINT) AS STRING), ')')),
           ' | ') AS Valor
  FROM {ORO}.ranking_productos
),
checks AS (
  SELECT 1 AS Orden, 'bronce.clientes · filas' AS Chequeo, '100' AS Esperado,
         CAST((SELECT count(*) FROM {catalogo}.bronce.clientes) AS STRING) AS Obtenido
  UNION ALL SELECT 2, 'bronce.productos · filas', '100', CAST((SELECT count(*) FROM {catalogo}.bronce.productos) AS STRING)
  UNION ALL SELECT 3, 'bronce.ventas · filas', '100', CAST((SELECT count(*) FROM {catalogo}.bronce.ventas) AS STRING)
  UNION ALL SELECT 4, 'plata.clientes · versiones / vigentes / descartadas', '64 / 37 / 9',
    concat_ws(' / ', CAST((SELECT count(*) FROM {PLATA}.clientes) AS STRING),
                     CAST((SELECT count_if(EsActual) FROM {PLATA}.clientes) AS STRING),
                     CAST((SELECT Descartadas FROM ctl WHERE Tabla = 'clientes') AS STRING))
  UNION ALL SELECT 5, 'plata.productos · versiones / vigentes / descartadas', '47 / 19 / 9',
    concat_ws(' / ', CAST((SELECT count(*) FROM {PLATA}.productos) AS STRING),
                     CAST((SELECT count_if(EsActual) FROM {PLATA}.productos) AS STRING),
                     CAST((SELECT Descartadas FROM ctl WHERE Tabla = 'productos') AS STRING))
  UNION ALL SELECT 6, 'plata.ventas · ventas / descartadas / monto', '70 / 20 / 3530000',
    concat_ws(' / ', CAST((SELECT count(*) FROM {PLATA}.ventas) AS STRING),
                     CAST((SELECT Descartadas FROM ctl WHERE Tabla = 'ventas') AS STRING),
                     CAST((SELECT CAST(sum(Monto) AS BIGINT) FROM {PLATA}.ventas) AS STRING))
  UNION ALL SELECT 7, 'oro.ventas_diarias · filas / días con 7 ventas', '10 / 10',
    concat_ws(' / ', CAST((SELECT count(*) FROM {ORO}.ventas_diarias) AS STRING),
                     CAST((SELECT count_if(NumeroVentas = 7) FROM {ORO}.ventas_diarias) AS STRING))
  UNION ALL SELECT 8, 'oro.ranking_productos · top 3',
    'Leche Entera 6 U (538200) | Café Molido 500 G (510300) | Aceite De Oliva 1 L (492000)',
    (SELECT Valor FROM top3)
  UNION ALL SELECT 9, 'oro.ventas_por_ciudad · ciudad con más ventas', 'Cartagena',
    (SELECT Ciudad FROM {ORO}.ventas_por_ciudad WHERE Puesto = 1 LIMIT 1)
)
SELECT Chequeo, Esperado, Obtenido, Esperado = Obtenido AS Ok FROM checks ORDER BY Orden
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Detalle por día

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {ORO}.ventas_diarias ORDER BY Fecha"))
