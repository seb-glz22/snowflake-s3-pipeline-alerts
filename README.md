# Snowflake ↔ AWS S3 Pipeline & Email Alerts (`cities`)

[![GitHub Pages](https://img.shields.io/badge/GitHub%20Pages-Gu%C3%ADa%20Interactiva%20Web-0284C7?style=flat-square&labelColor=0F1E36)](https://seb-glz22.github.io/snowflake-s3-pipeline-alerts/)
[![Documentación Zero-Black-Box](https://img.shields.io/badge/Documentaci%C3%B3n%20(ES)-Zero--Black--Box-6D28D9?style=flat-square&labelColor=0F1E36)](papers/documentacion-zero-black-box.md)
[![Enunciado del Taller](https://img.shields.io/badge/Taller-Pr%C3%A1ctica%20Snowflake%202-D97706?style=flat-square&labelColor=0F1E36)](taller/enunciado-practica-snowflake-2.md)

Proyecto práctico y simplificado de **ingeniería de datos en la nube con Snowflake y Amazon S3** basado en el dataset global de ciudades (`cities.parquet` · `148,061` filas y `country_annotation.parquet` · `219` filas).

Resuelve de forma directa y reproducible —tanto para una persona en **Snowsight** como para un agente de IA— los objetivos del taller universitario del Módulo 2 (*Bases de datos de nueva generación*):

1. **Integrar Amazon S3 y Snowflake** mediante **1 única política IAM** de lectura/escritura y **1 único External Stage** (modelo simplificado de laboratorio, acompañado de su evolución productiva hacia `STORAGE INTEGRATION` + mínimo privilegio).
2. **Ingestar y exportar datos en Apache Parquet** (`S3 → Snowflake` y `Snowflake → S3`) junto con los objetos fundamentales de Snowflake (`CLUSTER BY`, `VIEW`, `TRANSIENT TABLE`, `CLONE`, `SNOWPIPE`, `STREAM`, `TASK` y `PROCEDURE`).
3. **Alertar automáticamente por correo electrónico** cuando falle cualquier **Snowpipe**, **Task** o **Stored Procedure** mediante `NOTIFICATION INTEGRATION (TYPE = EMAIL)`, una vista unificada de metadatos (`V_PIPELINE_FAILURES`) y una alerta nativa (`CREATE ALERT`).

---

## Estructura del Repositorio

```text
.
├── README.md
├── .gitignore
├── taller/
│   └── enunciado-practica-snowflake-2.md          # Transcripción estructurada del enunciado oficial
├── assets/
│   └── diagrams/                                  # Diagramas SVG compatibles con GitHub Light y Dark
├── data/
│   ├── cities.parquet                             # 148,061 filas · 11 cols · 5.70 MiB (Snappy)
│   └── country_annotation.parquet                 # 219 filas · 4 cols · 8.22 KiB (Snappy)
├── aws/
│   ├── pol-s3-snowflake-rw.json                   # Política IAM única R/W (modelo simplificado)
│   └── production-reference/
│       └── trust-policy-storage-integration.json  # Referencia de Trust Policy para producción (IAM Role)
├── sql/
│   ├── 01_setup_y_stage_s3.sql                    # DB, Schema, File Formats y Stage único R/W
│   ├── 02_ingesta_y_objetos_base.sql              # Tablas, COPY INTO Parquet, View, Clone, Pipe, Stream, Task
│   ├── 03_exportar_snowflake_a_s3.sql             # Copia Snowflake -> S3 (Parquet/CSV) + Procedure SQL
│   ├── 04_sistema_alertas_email.sql               # Notification Integration + Vista unificada + CREATE ALERT
│   └── 05_pruebas_verificacion.sql                # Pruebas end-to-end y pausa de costes (SUSPEND)
├── papers/
│   └── documentacion-zero-black-box.md            # Documentación Zero-Black-Box completa (8 capítulos + 5 SVG)
└── docs/                                          # Guía Interactiva Web estática lista para GitHub Pages (/docs)
    ├── .nojekyll
    ├── index.html
    ├── styles.css
    └── app.js
```

---

## Ejecución Rápida en 5 Pasos

1. **AWS S3 + IAM:** Sube [`data/cities.parquet`](data/cities.parquet) y [`data/country_annotation.parquet`](data/country_annotation.parquet) a `s3://<TU-BUCKET-S3>/cities-workshop/input/`. Crea un usuario IAM con la política [`aws/pol-s3-snowflake-rw.json`](aws/pol-s3-snowflake-rw.json) (reemplazando `<TU-BUCKET-S3>`).
2. **Configuración base y Stage:** Reemplaza los marcadores `<...>` en [`sql/01_setup_y_stage_s3.sql`](sql/01_setup_y_stage_s3.sql) y ejecútalo en Snowsight. Confirma que `LIST @STG_S3_CITIES/input/` muestra los 2 archivos `.parquet`.
3. **Ingesta y objetos Snowflake:** Ejecuta [`sql/02_ingesta_y_objetos_base.sql`](sql/02_ingesta_y_objetos_base.sql) para poblar `CITIES` (`148,061` filas) y `COUNTRY_ANNOTATION` (`219` filas), además de la vista, tabla `TRANSIENT`, clon `ZERO-COPY`, `SNOWPIPE`, `STREAM` y `TASK`.
4. **Exportación Snowflake → S3 y Alertas Email:** Ejecuta [`sql/03_exportar_snowflake_a_s3.sql`](sql/03_exportar_snowflake_a_s3.sql) para exportar a S3 y crear el procedimiento `SP_EXPORT_CITIES_TO_S3`. Luego sustituye `<TU_EMAIL_VERIFICADO>` en [`sql/04_sistema_alertas_email.sql`](sql/04_sistema_alertas_email.sql) (correo verificado en tu perfil de Snowsight) y ejecútalo para habilitar el correo, la vista `V_PIPELINE_FAILURES` y la alerta `ALERT_PIPELINE_FAILURES`.
5. **Validación y control de costes:** Ejecuta bloque por bloque [`sql/05_pruebas_verificacion.sql`](sql/05_pruebas_verificacion.sql) para probar la exportación OK, el fallo controlado de Procedure, el fallo controlado de Task, el envío de correo vía `EXECUTE ALERT` y el apagado (`SUSPEND`) de tareas, alertas y warehouse.

---

## Notas de Seguridad y Datos

- **Cero credenciales reales:** Todos los scripts y políticas JSON usan marcadores `<...>`. Para entornos productivos, sustituye las claves estáticas del Stage por una `STORAGE INTEGRATION` respaldada por IAM Role + `ExternalId` (ver plantilla en [`aws/production-reference/trust-policy-storage-integration.json`](aws/production-reference/trust-policy-storage-integration.json)) y separa permisos de lectura y escritura bajo el principio de mínimo privilegio.
- **Integridad de `cities.parquet`:** Durante la conversión desde CSV se desactivó el parseo automático de `"NA"` como nulo para preservar intactos los **48 registros de Namibia (`country_code = 'NA'`)** y evitar pérdida silenciosa de datos.
