# Taller 1 · Productos de Datos Batch y Real Time

Ingeniería de Datos e IA con Databricks (19 ed.). Dos productos de datos con arquitectura medallón
(bronce → plata → oro) en Databricks Free Edition, con cómputo serverless y Unity Catalog.

| Producto | Tipo | Ejecución |
|---|---|---|
| Comercial | Batch: clientes, productos y ventas con historial SCD2 | `Job_Comercial`, programado cada 24 h |
| Telemetría | Real time: lecturas de sensores de temperatura | `Job_Telemetria`, trigger de llegada de archivo |

## Estructura

```
├── README.md
└── ProductosDeDatos/
    ├── Comercial/resources/notebook/
    │   ├── 0.Nb_Configuracion
    │   ├── 1.Nb_Bronce_Comercial
    │   ├── 2.1.Nb_Plata_Clientes_SCD2
    │   ├── 2.2.Nb_Plata_Productos_SCD2
    │   ├── 2.3.Nb_Plata_Ventas
    │   ├── 3.Nb_Oro_Comercial
    │   └── 9.Nb_Reiniciar_Comercial
    └── Telemetria/resources/notebook/
        ├── 0.Nb_Configuracion
        ├── 1.Nb_Bronce_Telemetria
        ├── 2.Nb_Plata_Telemetria
        ├── 3.Nb_Oro_Telemetria
        └── 9.Nb_Reiniciar_Telemetria
```

## Convenciones

- Plata y oro: columnas en PascalCase y `COMMENT` en cada columna.
- Bronce: el dato como llega, más `_archivo` y `_fecha_ingesta`.
- Cada notebook empieza con una celda Markdown: qué hace, qué lee y qué escribe.
- Catálogo y volumen en widgets, nunca escritos a mano en cada celda.
- Sin rutas `dbfs:/`: los archivos van en volúmenes de Unity Catalog.

## Entregables

| Entregable | Estado |
|---|---|
| URL del repositorio | Listo |
| Capturas de Job_Comercial (tareas, trigger y ejecución exitosa) | En proceso |
| Captura de la validación 3.8 | En proceso |
| Capturas de Job_Telemetria (tareas, trigger y ejecución exitosa) | En proceso |
| Captura de la validación 4.7 | En proceso |