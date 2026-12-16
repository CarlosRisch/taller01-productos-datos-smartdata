# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 9 · Reiniciar Comercial
# MAGIC
# MAGIC Borra capas del producto Comercial para volver a cargar desde cero. No es parte del job: se usa a mano y no hace nada si el widget `confirmar` no vale exactamente `SI`.
# MAGIC
# MAGIC | alcance | Qué borra | Qué conserva |
# MAGIC |---|---|---|
# MAGIC | oro | Las 4 tablas de oro | Bronce, plata y archivos |
# MAGIC | plata | Plata (incluida la marca de agua) y oro | Bronce y archivos |
# MAGIC | bronce | Bronce, plata y oro (COPY INTO vuelve a cargar todos los archivos) | Archivos del volumen |
# MAGIC | todo | El catálogo completo, incluidos los archivos del volumen | Nada |
# MAGIC
# MAGIC **Lee:** widgets `catalogo`, `volumen`, `alcance`, `confirmar`
# MAGIC
# MAGIC **Escribe:** borra según el alcance y ejecuta `0.Nb_Configuracion` para recrear la estructura vacía.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Widgets
# MAGIC `dropdown` muestra una lista cerrada. No se puede escribir un alcance que no exista.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")
dbutils.widgets.dropdown("alcance", "oro", ["oro", "plata", "bronce", "todo"], "Alcance")
dbutils.widgets.text("confirmar", "NO", "Escribe SI para confirmar")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen = dbutils.widgets.get("volumen").strip()
alcance = dbutils.widgets.get("alcance")
confirmar = dbutils.widgets.get("confirmar").strip()

TABLAS = {
    "oro": ["oro.ventas_diarias", "oro.ventas_por_ciudad", "oro.ranking_productos", "oro.clientes_top"],
    "plata": ["plata.clientes", "plata.productos", "plata.ventas", "plata.control_procesamiento"],
    "bronce": ["bronce.clientes", "bronce.productos", "bronce.ventas"],
}
CAPAS = {"oro": ["oro"], "plata": ["plata", "oro"], "bronce": ["bronce", "plata", "oro"]}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Borrar
# MAGIC `dbutils.notebook.exit` detiene el notebook si no hay confirmación.

# COMMAND ----------

if confirmar != "SI":
    dbutils.notebook.exit(f"Sin cambios: para reiniciar '{alcance}' escribe SI en el widget confirmar.")

borrado = []
if alcance == "todo":
    spark.sql(f"DROP CATALOG IF EXISTS {catalogo} CASCADE")
    borrado.append(f"catálogo {catalogo} (incluye los archivos del volumen)")
else:
    for capa in CAPAS[alcance]:
        for tabla in TABLAS[capa]:
            spark.sql(f"DROP TABLE IF EXISTS {catalogo}.{tabla}")
            borrado.append(f"{catalogo}.{tabla}")

print("Borrado:\n  " + "\n  ".join(borrado))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recrear la estructura vacía
# MAGIC Ejecuta `0.Nb_Configuracion` (idempotente) para que el job pueda correr de inmediato. Si el alcance fue `todo`, sube de nuevo los archivos al volumen antes de ejecutar el job.
# MAGIC
# MAGIC `dbutils.notebook.run` ejecuta otro notebook y le pasa parámetros: así reutilizamos el 0 en vez de copiar su código.

# COMMAND ----------

dbutils.notebook.run("./0.Nb_Configuracion", 600, {"catalogo": catalogo, "volumen": volumen})
print(f"Reinicio '{alcance}' terminado. Estructura recreada con 0.Nb_Configuracion.")

# COMMAND ----------


