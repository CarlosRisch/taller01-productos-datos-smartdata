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
├── .gitignore
└── ProductosDeDatos/
    ├── Comercial/resources/
    │   ├── Job_Comercial.yml
    │   ├── dashboard/
    │   │   └── Dashboard_Comercial.lvdash.json
    │   └── notebook/
    │       ├── 0.Nb_Configuracion
    │       ├── 1.Nb_Bronce_Comercial
    │       ├── 2.1.Nb_Plata_Clientes_SCD2
    │       ├── 2.2.Nb_Plata_Productos_SCD2
    │       ├── 2.3.Nb_Plata_Ventas
    │       ├── 3.Nb_Oro_Comercial
    │       └── 9.Nb_Reiniciar_Comercial
    └── Telemetria/resources/
        ├── Job_Telemetria.yml
        └── notebook/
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

## Cómo ejecutarlo

### Comercial (batch)
1. Ejecutar `0.Nb_Configuracion` (catálogo `comercial`, volumen `archivos`).
2. Por cada día, del 20261101 al 20261110: subir `clientes_`, `productos_` y `ventas_` del día a su carpeta en `/Volumes/comercial/landing/archivos/` y ejecutar `Job_Comercial` (programado cada 24 h).
3. Validación 3.8: última celda de `3.Nb_Oro_Comercial`.

### Telemetría (real time)
1. Ejecutar `0.Nb_Configuracion` (catálogo `telemetria`).
2. Subir `lecturas_001.csv` … `lecturas_010.csv` de uno en uno a `/Volumes/telemetria/landing/eventos/`. Cada archivo dispara `Job_Telemetria` (trigger de llegada de archivo).
3. Validación 4.7: celda de validación de `3.Nb_Oro_Telemetria`.
4. Pausar el trigger al terminar.

## Diseño
- **Idempotencia en todas las capas:** COPY INTO y checkpoints en bronce; marca de agua (`plata.control_procesamiento`) y MERGE por llave en plata; CREATE OR REPLACE en oro.
- **SCD2 con un solo MERGE** (patrón de fuente duplicada) y comparación con `<=>` después de limpiar, para no crear versiones falsas.
- **Ventas unidas a la versión vigente en la fecha de la venta**, no a la versión actual.
- **Supuestos:** si un cliente o producto cambia dos veces el mismo día, se guarda el último cambio. En Telemetría, 200 − 160 = 40 filas no llegan a plata: 20 inválidas y 20 duplicadas (dentro del archivo o reenviadas).

## Entregables

| Entregable | Estado |
|---|---|
| URL del repositorio | Completado |
| Capturas de Job_Comercial (tareas, trigger y ejecución exitosa) | Completado |
| Captura de la validación 3.8 | Completado |
| Capturas de Job_Telemetria (tareas, trigger y ejecución exitosa) | Completado |
| Captura de la validación 4.7 | Completado |

## Puntos extra

- **taskValues + If/else:** `1.Nb_Bronce_Comercial` publica `archivos_cargados`, la tarea `Hay_Archivos_Nuevos` de `Job_Comercial` salta plata y oro si no llegó ningún archivo.
- **Reinicio:** `9.Nb_Reiniciar_Comercial` y `9.Nb_Reiniciar_Telemetria`, con widgets `alcance` y `confirmar = SI`.
- **Dashboard AI/BI:** `ProductosDeDatos/Comercial/resources/dashboard/Dashboard_Comercial` sobre las tablas de oro.