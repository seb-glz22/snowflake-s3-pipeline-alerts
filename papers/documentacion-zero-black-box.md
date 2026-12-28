<p align="center">
  <a href="../README.md">← Resumen Ejecutivo (README)</a> ·
  <a href="../taller/enunciado-practica-snowflake-2.md">Enunciado del Taller</a> ·
  <strong>Documentación Zero-Black-Box (ES)</strong>
</p>

# Documentación Zero-Black-Box: Pipeline Snowflake ↔ AWS S3 y Sistema de Alertas por Email

> **Propósito de esta guía:** Entender con claridad cómo se conectan **Amazon S3**, **AWS IAM** y **Snowflake** para mover datos en formato **Apache Parquet** en ambos sentidos y vigilar automáticamente fallos de *Snowpipes*, *Tasks* y *Procedures* por correo electrónico, sin cajas negras ni código sobre-diseñado.  
> **Metodología:** Documentación Zero-Black-Box · **Lente:** `L3 · Pedagógica` · **Idioma:** Español · **Repositorio:** `snowflake-s3-pipeline-alerts`

---

## Capítulo 1 · Bienvenida, el mapa del puerto y el dataset `cities.parquet`

### Qué vas a conseguir con este repositorio

Esta guía parte de un entorno que ya te suena de clase —Snowsight, Amazon S3, políticas IAM y formato Parquet—, así que vamos directo al grano sobre **cómo encajan todas las piezas en este taller** para resolver tres objetivos concretos de [`taller/enunciado-practica-snowflake-2.md`](../taller/enunciado-practica-snowflake-2.md):

1. **Conectar AWS S3 y Snowflake sin fricción innecesaria:** un único usuario IAM con una sola política de lectura/escritura (`pol-s3-snowflake-rw.json`) y un único *External Stage* (`@STG_S3_CITIES`) que sirve tanto para ingestar datos como para exportarlos.
2. **Copiar datos desde Snowflake hacia S3 en Parquet (y CSV opcional):** mediante `COPY INTO @STG_S3_CITIES/exports/...` y un *Stored Procedure* SQL corto que cualquier persona o agente de IA puede ejecutar sin dependencias externas.
3. **Recibir alertas automáticas por email ante fallos:** una vista en tiempo real (`V_PIPELINE_FAILURES`) que vigila a la vez *Tasks*, *Snowpipes* y *Procedures*, conectada a una alerta nativa (`ALERT_PIPELINE_FAILURES`).

> [!TIP]
> **Qué dejamos fuera a propósito:** este repositorio **no** incluye configuración de MCP (ya vive en su repositorio dedicado) ni procedimientos Python de cientos de líneas. Aquí priorizamos sentencias SQL simples y verificables; las medidas de seguridad de producción (como sustituir claves estáticas por `STORAGE INTEGRATION` y separar dos *Stages* por mínimo privilegio) las abordaremos juntas en el Capítulo 7.

### El mapa completo: el «Puerto Logístico en la Nube»

Para no memorizar nombres sueltos de AWS y Snowflake, imagina todo el proyecto como un **puerto logístico**:

![Mapa del Puerto Logístico en la Nube](../assets/diagrams/01-mapa-puerto-cloud.svg)

| Pieza del Puerto | Herramienta real en este repo | Papel concreto en 1 línea |
| :--- | :--- | :--- |
| **Almacén portuario** | **Amazon S3** (`cities-workshop/`) | Guarda los contenedores originales (`input/`) y los envíos salientes (`exports/`). |
| **Aduana y pase de acceso** | **AWS IAM** (`pol-s3-snowflake-rw.json`) | Define qué puerta del almacén puede abrir Snowflake y qué acciones tiene permitidas. |
| **Muelle bidireccional** | **External Stage** (`@STG_S3_CITIES`) | Punto de enlace dentro de Snowflake por donde entran y salen archivos hacia S3. |
| **Flota de grúas (cómputo)** | **Virtual Warehouse** (`COMPUTE_WH`) | Motor que ejecuta tus consultas y copias; solo consume créditos mientras está encendido. |
| **Cintas automáticas** | **Snowpipe · Stream · Task · Procedure** | Automatizan cargas nuevas, detectan cambios en tablas y encapsulan exportaciones repetibles. |
| **Torre de control con sirena** | **Vista + `ALERT` + `NOTIFICATION INTEGRATION`** | Detecta cualquier fallo reciente en las cintas y dispara un correo directo a tu bandeja. |

### La mercancía real: `cities.parquet` y el caso real de Namibia (`'NA'`)

En lugar de mover CSVs crudos y pesados, el repositorio empaqueta copias limpias del dataset del curso en formato **Apache Parquet** (compresión *Snappy*):

| Archivo en `data/` | Filas | Columnas | Peso CSV original | Peso `.parquet` | Ahorro |
| :--- | ---: | :---: | ---: | ---: | :---: |
| [`data/cities.parquet`](../data/cities.parquet) | `148,061` | `11` | `12.67 MiB` | **`5.70 MiB`** | **`-55.0%`** |
| [`data/country_annotation.parquet`](../data/country_annotation.parquet) | `219` | `4` | `8.40 KiB` | **`8.22 KiB`** | `-2.1%` |

Durante la conversión desde CSV apareció un fallo clásico de ingeniería de datos: al leer `cities.csv` con la configuración por defecto de `pandas`, **48 ciudades reales aparecían con `country_code = NULL`**. No eran datos perdidos: el código ISO-2 de **Namibia** es **`NA`**, y los lectores CSV suelen interpretarlo como *Not Available* (`NULL`). Al desactivar el parseo automático de literales nulos (`keep_default_na=False`), las **48 filas de Namibia (`'NA'`)** y su registro espejo en `country_annotation.parquet` (`'na'`) quedaron íntegros, conservando únicamente los `31` `wikidataid` genuinamente vacíos.

> [!NOTE]
> ### `UNBOXED` · Key Takeaways — Capítulo 1: El mapa del puerto y el dataset
> - **Arquitectura mínima ejecutable:** toda la solución gira en torno a **1 política IAM R/W**, **1 Stage bidireccional (`@STG_S3_CITIES`)**, **5 scripts SQL ordenados (`01`–`05`)** y **1 alerta unificada por email**.
> - **Una sola metáfora para orientarte:** S3 almacena, IAM autoriza, el Stage enlaza, el Warehouse mueve los datos, Pipe/Stream/Task/Procedure automatizan y la Torre de Alertas avisa cuando algo se rompe.
> - **Parquet + higiene real desde el origen:** `cities.parquet` reduce el peso a menos de la mitad (`5.70 MiB`) preservando el esquema tipado y los `48` registros reales de Namibia (`'NA'`).
