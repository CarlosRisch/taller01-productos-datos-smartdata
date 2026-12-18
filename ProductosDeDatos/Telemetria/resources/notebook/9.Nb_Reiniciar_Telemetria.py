# Databricks notebook source
# MAGIC %md
# MAGIC # 9 · Reiniciar Telemetría
# MAGIC
# MAGIC Borra capas del producto Telemetría para volver a cargar desde cero. No es parte del job y no hace nada si `confirmar` no vale exactamente `SI`.
# MAGIC
# MAGIC | alcance | Qué borra | Qué conserva |
# MAGIC |---|---|---|
# MAGIC | oro | Las 3 tablas de oro | Bronce, plata, checkpoints y archivos |
# MAGIC | plata | plata.lecturas, su checkpoint y oro | Bronce y archivos |
# MAGIC | bronce | Bronce, plata, oro y los dos checkpoints (los archivos se vuelven a leer) | Archivos del volumen |
# MAGIC | todo | El catálogo completo, incluidos los archivos | Nada |
# MAGIC
# MAGIC **Escribe:** borra según el alcance y ejecuta `0.Nb_Configuracion` para recrear la estructura.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Widgets

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen_eventos", "eventos", "Volumen de llegada")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")
dbutils.widgets.dropdown("alcance", "oro", ["oro", "plata", "bronce", "todo"], "Alcance")
dbutils.widgets.text("confirmar", "NO", "Escribe SI para confirmar")

catalogo = dbutils.widgets.get("catalogo").strip()
volumen_eventos = dbutils.widgets.get("volumen_eventos").strip()
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints").strip()
alcance = dbutils.widgets.get("alcance")
confirmar = dbutils.widgets.get("confirmar").strip()

ruta_checkpoints = f"/Volumes/{catalogo}/bronce/{volumen_checkpoints}"
TABLAS = {
    "oro": ["oro.ultima_lectura_dispositivo", "oro.tendencia_lecturas", "oro.resumen_10_minutos"],
    "plata": ["plata.lecturas"],
    "bronce": ["bronce.lecturas"],
}
CHECKPOINTS = {"plata": ["plata_lecturas"], "bronce": ["bronce_lecturas"]}
CAPAS = {"oro": ["oro"], "plata": ["plata", "oro"], "bronce": ["bronce", "plata", "oro"]}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Borrar
# MAGIC `dbutils.fs.rm(ruta, True)` borra una carpeta con todo su contenido.

# COMMAND ----------

if confirmar != "SI":
    dbutils.notebook.exit(f"Sin cambios: para reiniciar '{alcance}' escribe SI en el widget confirmar.")

borrado = []
if alcance == "todo":
    spark.sql(f"DROP CATALOG IF EXISTS {catalogo} CASCADE")
    borrado.append(f"catálogo {catalogo} (incluye archivos y checkpoints)")
else:
    for capa in CAPAS[alcance]:
        for tabla in TABLAS[capa]:
            spark.sql(f"DROP TABLE IF EXISTS {catalogo}.{tabla}")
            borrado.append(f"{catalogo}.{tabla}")
        for checkpoint in CHECKPOINTS.get(capa, []):
            dbutils.fs.rm(f"{ruta_checkpoints}/{checkpoint}", True)
            borrado.append(f"checkpoint {checkpoint}")

print("Borrado:\n  " + "\n  ".join(borrado))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Recrear

# COMMAND ----------

dbutils.notebook.run("./0.Nb_Configuracion", 600, {
    "catalogo": catalogo,
    "volumen_eventos": volumen_eventos,
    "volumen_checkpoints": volumen_checkpoints,
})
print(f"Reinicio '{alcance}' terminado. Estructura recreada con 0.Nb_Configuracion.")
