<p align="center">
  <a href="../README.md">← Resumen Ejecutivo (README)</a> ·
  <a href="../taller/enunciado-practica-snowflake-2.md">Enunciado del Taller</a> ·
  <strong>Documentación Zero-Black-Box (ES)</strong> ·
  <a href="https://seb-glz22.github.io/snowflake-s3-pipeline-alerts/">Guía Interactiva Web</a>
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

---

## Capítulo 2 · AWS S3 e IAM: la aduana y nuestra política única R/W

En AWS, **todo acceso a S3 nace denegado por defecto** (*implicit deny*). Si Snowflake intenta listar un bucket o escribir un archivo sin permiso explícito, la aduana de AWS IAM le cierra la puerta al instante.

### Cómo leer nuestra política real (`aws/pol-s3-snowflake-rw.json`)

En lugar de repasar teoría abstracta de IAM, abramos directamente el archivo que controla nuestro puerto: [`aws/pol-s3-snowflake-rw.json`](../aws/pol-s3-snowflake-rw.json). Toda política IAM se lee respondiendo cuatro preguntas: **`Effect`** (¿deja pasar o bloquea?), **`Action`** (¿qué verbos permite?), **`Resource`** (¿sobre qué puerta o carpeta?) y **`Condition`** (¿bajo qué candado adicional?).

![Anatomía de la política IAM única R/W](../assets/diagrams/02-aduana-iam-politica.svg)

El detalle que más errores genera cuando alguien escribe su primera política S3 es **por qué siempre hacen falta dos bloques (`Statement`) separados**:

1. **Bloque 1 — Nivel Bucket (`arn:aws:s3:::<TU-BUCKET-S3>`, sin `/*`):** autoriza **`s3:ListBucket`** y **`s3:GetBucketLocation`**, acotado por la condición `StringLike` sobre `s3:prefix` (`"cities-workshop"` y `"cities-workshop/*"`). Sin este bloque, Snowflake no puede ejecutar `LIST @STG_S3_CITIES` ni descubrir en qué región vive tu bucket; con la condición de prefijo evitamos que husmee en otras carpetas personales del mismo bucket.
2. **Bloque 2 — Nivel Objetos (`arn:aws:s3:::<TU-BUCKET-S3>/cities-workshop/*`, con `/*`):** autoriza los verbos sobre los archivos concretos dentro de esa carpeta:

| Permiso IAM (`Action`) | Qué hace en lenguaje claro | Qué sentencia de Snowflake lo necesita |
| :--- | :--- | :--- |
| `s3:ListBucket` + `s3:GetBucketLocation` | Ver el inventario de la carpeta y la región del bucket. | `LIST @STG_S3_CITIES/input/` |
| `s3:GetObject` + `s3:GetObjectVersion` | Leer los bytes de un `.parquet` o `.csv` existente. | `COPY INTO CITIES FROM @STG_S3_CITIES/...` |
| `s3:PutObject` | Crear o subir archivos nuevos desde Snowflake hacia S3. | `COPY INTO @STG_S3_CITIES/exports/... FROM (...)` |
| `s3:DeleteObject` | Borrar o reemplazar un archivo cuando se usa `OVERWRITE = TRUE`. | Re-exportaciones con `OVERWRITE = TRUE` o `REMOVE` |

### Por qué usamos 1 usuario IAM + 1 política + claves estáticas (y por qué es un atajo honesto)

En la clase vimos el camino estándar de producción: crear un **IAM Role** y enlazarlo con una **`STORAGE INTEGRATION`** de Snowflake mediante una *Trust Policy* (`sts:AssumeRole` + `ExternalId`). Sin embargo, en el taller real **Snowsight rechazó la lectura contra AWS con el rol inicial**, bloqueando el avance del ejercicio.

Para desbloquear la práctica y simplificar al máximo la arquitectura de aprendizaje tomamos dos decisiones conscientes:
- **Un único usuario IAM con claves temporales (`AWS_KEY_ID` / `AWS_SECRET_KEY`)** inyectadas en el `STAGE` mediante marcadores `<...>` (nunca versionadas en Git).
- **Una sola política R/W y un solo Stage (`@STG_S3_CITIES`)** en lugar de mantener dos usuarios, dos políticas y dos *Stages* separados (uno de solo lectura y otro de lectura/escritura).

> [!IMPORTANT]
> **Límite claro entre laboratorio y producción:** esta simplificación reduce a la mitad las piezas para aprender el flujo completo sin fricción, pero **no debe usarse en producción**. En el **Capítulo 7** veremos cómo migrar exactamente este mismo Stage a `STORAGE INTEGRATION` + `IAM Role` (usando la plantilla ya incluida en [`aws/production-reference/trust-policy-storage-integration.json`](../aws/production-reference/trust-policy-storage-integration.json)) y cómo separar permisos de lectura y escritura bajo el principio de mínimo privilegio.

> [!NOTE]
> ### `UNBOXED` · Key Takeaways — Capítulo 2: La aduana AWS IAM
> - **Dos recursos obligatorios en S3:** el bucket sin barra (`arn:aws:s3:::<bucket>`) gobierna `ListBucket`; el prefijo con asterisco (`.../cities-workshop/*`) gobierna `GetObject`, `PutObject` y `DeleteObject`.
> - **Un solo candado de alcance:** `Condition` con `s3:prefix` confina a Snowflake dentro de `cities-workshop/*`, protegiendo el resto de tu bucket.
> - **Simplificación declarada:** 1 usuario + 1 política R/W + 1 Stage resuelven el taller limpiamente; las claves estáticas son un atajo temporal documentado que en producción se reemplaza por `STORAGE INTEGRATION`.

---

## Capítulo 3 · La caja de herramientas de Snowflake: qué es, qué necesita y qué entrega

A lo largo de las dos sesiones de clase aparecieron casi diez objetos distintos de Snowflake. Si los miras como código suelto abruma; si los ordenas por **qué papel cumplen en el puerto**, cada uno tiene una función inconfundible.

### 3.1 Cimientos del puerto: cómputo, contenedores, muelle y orden interno

- **Virtual Warehouse (`COMPUTE_WH`) — *La flota de grúas*:**
  - **Qué es:** la capacidad de cómputo independiente del almacenamiento que ejecuta tus consultas y `COPY INTO`.
  - **Qué necesita:** estar encendido (`RESUME`, o con `AUTO_RESUME = TRUE`) y que tu rol tenga `USAGE`.
  - **Qué entrega y cuándo importa:** potencia bajo demanda facturada por segundos activos. Apagarlo (`ALTER WAREHOUSE COMPUTE_WH SUSPEND`) o dejar `AUTO_SUSPEND` corto es la regla #1 para no quemar créditos académicos.
- **File Format (`FF_PARQUET` / `FF_CSV_EXPORT`) — *La etiqueta estándar del contenedor*:**
  - **Qué es:** el diccionario que le dice a Snowflake cómo abrir o empaquetar un archivo (tipo `PARQUET` con compresión `SNAPPY`, o `CSV` con delimitador `,`).
  - **Qué necesita:** existir antes de ejecutar `COPY INTO` o `CREATE STAGE`.
  - **Qué entrega:** lecturas limpias sin errores de formato. Con Parquet habilita dos superpoderes: **`MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE`** al cargar (mapea cada columna por nombre, sin depender del orden) y **`HEADER = TRUE`** al exportar (conserva los nombres reales de columna en vez de generar `_COL_0`, `_COL_1`).
- **External Stage (`@STG_S3_CITIES`) — *El muelle bidireccional*:**
  - **Qué es:** un puntero nombrado dentro de Snowflake hacia la ruta `s3://<TU-BUCKET-S3>/cities-workshop/`. No duplica datos: apunta al bucket.
  - **Qué necesita:** una URL S3 válida, credenciales (o `STORAGE INTEGRATION`) y un `FILE_FORMAT` por defecto.
  - **Qué entrega:** una sola dirección corta (`@STG_S3_CITIES`) para listar (`LIST`), cargar (`COPY INTO tabla FROM @STG...`) y descargar resultados hacia S3 (`COPY INTO @STG... FROM (...)`).
- **Clusterización (`CLUSTER BY (country_code)`) — *Cajas con rotuladores ordenados por colores*:**
  - **Qué es:** Snowflake guarda las tablas divididas en bloques internos llamados *micro-particiones*. Sin clusterización, las ciudades de España quedan repartidas en decenas de cajas mezcladas; con `CLUSTER BY (country_code)`, Snowflake agrupa juntas las filas del mismo país.
  - **Qué entrega:** **micro-partition pruning** (poda automática): cuando filtras `WHERE country_code = 'ES'`, Snowflake abre solo las cajas de España e ignora el resto del planeta.
  - **Trampa clave que debes evitar:** **no envuelvas la columna clusterizada en una función** (`WHERE UPPER(country_code) = 'ES'`). Al aplicar `UPPER()`, Snowflake deja de poder descartar micro-particiones por metadatos y vuelve a escanear toda la tabla. Usa `WHERE country_code = 'ES'` directo.

### 3.2 Tres formas de guardar o mostrar resultados sin desperdiciar almacenamiento

| Objeto en este repo | Qué es en lenguaje claro | ¿Duplica espacio en disco? | Time Travel / Fail-safe | Cuándo usarlo |
| :--- | :--- | :---: | :---: | :--- |
| **View** (`V_CITIES_ENRICHED`) | Una **consulta guardada** (`CITIES LEFT JOIN COUNTRY_ANNOTATION`). | **No** (`0` bytes extra) | No aplica | Cuando quieres datos siempre frescos sin materializar otra tabla. |
| **Transient Table** (`T_CITIES_ES`) | Tabla física **sin red de seguridad larga** (poco Time Travel, `0` Fail-safe). | Sí | Mínimo (0–1 día) | Tablas intermedias o derivados fáciles de regenerar donde quieres bajar el coste de almacenamiento. |
| **Zero-Copy Clone** (`CITIES_BACKUP_CLONE`) | **Fotografía instantánea** de `CITIES` creada solo con punteros de metadatos. | **No** *(solo paga los cambios futuros)* | Hereda de la tabla | Respaldos antes de pruebas destructivas o entornos de test en 1 segundo. |

### 3.3 Los cuatro motores de automatización: quién dispara qué

Es muy común mezclar *Snowpipe*, *Stream*, *Task* y *Stored Procedure*. Este mapa resume sus fronteras exactas:

![Caja de herramientas de automatización en Snowflake](../assets/diagrams/03-caja-herramientas-snowflake.svg)

| Herramienta | Qué dispara su ejecución | Qué necesita | Qué entrega en este repo | Cuándo NO usarla |
| :--- | :--- | :--- | :--- | :--- |
| **Snowpipe** (`PIPE_CITIES_PARQUET`) | Un **archivo nuevo** depositado en S3 (vía notificación SQS). | `External Stage` + `COPY INTO` + *Event Notification* en S3. | Ingesta continua en `CITIES` con cómputo *serverless* (sin encender tu Warehouse). | No sirve para exportar de Snowflake a S3 ni para lógica condicional compleja. |
| **Stream** (`STREAM_CITIES_NEW`) | No ejecuta nada por sí solo: **registra un marcapáginas** (*offset*) de filas insertadas (`APPEND_ONLY = TRUE`). | Una tabla origen (`CITIES`). | Expone solo las filas nuevas desde la última lectura y activa `SYSTEM$STREAM_HAS_DATA()`. | Si lees la tabla base (`CITIES`) en lugar del Stream, el marcapáginas nunca avanza. |
| **Task** (`TASK_REFRESH_CITIES_ES`) | Un **reloj (`SCHEDULE`)**, una condición (`WHEN SYSTEM$STREAM_HAS_DATA(...)`) o `EXECUTE TASK`. | Un Warehouse (`COMPUTE_WH`) y ser activada (`ALTER TASK ... RESUME`). | Inserción incremental automática en `T_CITIES_ES` solo cuando realmente llegan datos nuevos. | **Nunca dejarla en `RESUME` sin necesidad** en cuentas de laboratorio (cada disparo despierta el Warehouse). |
| **Stored Procedure** (`SP_EXPORT_CITIES_TO_S3`) | Una **llamada explícita** (`CALL ...`), ya sea manual, desde un agente o desde una `Task`. | Parámetros de entrada (`tabla`, `país`, `archivo`) y lógica SQL Scripting. | Ejecuta el `COPY INTO @STG_S3_CITIES/exports/...` y, si ocurre un fallo, lo captura en `EXCEPTION WHEN OTHER` y lo guarda en `PIPELINE_ERROR_LOG`. | No lo uses para una consulta fija sin parámetros ni manejo de errores (basta una `VIEW` o un SQL directo). |

> [!NOTE]
> ### `UNBOXED` · Key Takeaways — Capítulo 3: La caja de herramientas de Snowflake
> - **Separación limpia de responsabilidades:** `Warehouse` pone el músculo, `File Format` define la estructura del archivo, `External Stage` conecta con S3 y `CLUSTER BY` ordena las micro-particiones (siempre filtrando sin envolver la columna en funciones como `UPPER()`).
> - **Ahorro sin complejidad:** usa `VIEW` si no necesitas materializar, `TRANSIENT TABLE` para derivados recreables y `CLONE` para respaldos instantáneos sin duplicar gigabytes.
> - **Cuatro engranajes que no compiten entre sí:** `Snowpipe` ingesta archivos desde S3, `Stream` marca qué filas cambiaron, `Task` orquesta cuándo ejecutar y `Stored Procedure` encapsula lógica parametrizable con captura de errores.

---

## Capítulo 4 · Parte 1 del taller: recorrido guiado S3 ↔ Snowflake (`sql/01` a `sql/03`)

Este recorrido cubre de principio a fin la **primera mitad del enunciado** (*cargar el dataset en Snowflake y copiar datos desde una tabla de Snowflake hacia un bucket de S3*). Todos los scripts son autocontenidos y puedes ejecutarlos bloque a bloque en Snowsight o mediante un agente.

### Hito 1 · Preparar AWS S3, IAM y abrir el muelle único (`sql/01_setup_y_stage_s3.sql`)

**Qué estás haciendo realmente:** subir los dos `.parquet` limpios del repositorio a tu bucket S3, darle llave de acceso a un usuario IAM mediante [`aws/pol-s3-snowflake-rw.json`](../aws/pol-s3-snowflake-rw.json) y crear el único *External Stage* (`@STG_S3_CITIES`) que usaremos en todo el proyecto.

1. Sube [`data/cities.parquet`](../data/cities.parquet) y [`data/country_annotation.parquet`](../data/country_annotation.parquet) a la ruta `s3://<TU-BUCKET-S3>/cities-workshop/input/`.
2. En AWS IAM, crea una política pegando [`aws/pol-s3-snowflake-rw.json`](../aws/pol-s3-snowflake-rw.json) (sustituyendo `<TU-BUCKET-S3>`), asígnasela a un usuario IAM dedicado y genera sus *Access Keys* temporales.
3. Sustituye `<TU-BUCKET-S3>`, `<TU_AWS_KEY_ID>` y `<TU_AWS_SECRET_KEY>` en [`sql/01_setup_y_stage_s3.sql`](../sql/01_setup_y_stage_s3.sql) y ejecútalo en Snowsight:

```sql
CREATE OR REPLACE STAGE STG_S3_CITIES
    URL = 's3://<TU-BUCKET-S3>/cities-workshop/'
    CREDENTIALS = (
        AWS_KEY_ID     = '<TU_AWS_KEY_ID>'
        AWS_SECRET_KEY = '<TU_AWS_SECRET_KEY>'
    )
    FILE_FORMAT = FF_PARQUET
    DIRECTORY   = (ENABLE = TRUE);

LIST @STG_S3_CITIES/input/;
```

**Por qué este paso existe:** declarar `FILE_FORMAT = FF_PARQUET` y `DIRECTORY = (ENABLE = TRUE)` en el propio Stage simplifica los comandos siguientes y activa el índice de archivos del bucket dentro de Snowflake.

**✓ CHECKPOINT 1:** `LIST @STG_S3_CITIES/input/` devuelve exactamente 2 rutas `s3://...` (`cities.parquet` y `country_annotation.parquet`) sin errores de acceso.

---

### Hito 2 · Ingestar Parquet en Snowflake y desplegar objetos base (`sql/02_ingesta_y_objetos_base.sql`)

**Qué estás haciendo realmente:** crear las tablas `CITIES` (clusterizada por `country_code`) y `COUNTRY_ANNOTATION`, cargar los dos `.parquet` desde S3 y levantar la vista enriquecida, la tabla `TRANSIENT`, el clon *Zero-Copy*, el `SNOWPIPE`, el `STREAM` y la `TASK` (en pausa).

La pieza central de [`sql/02_ingesta_y_objetos_base.sql`](../sql/02_ingesta_y_objetos_base.sql) es la carga nativa de Parquet por nombre de columna:

```sql
COPY INTO CITIES
FROM @STG_S3_CITIES/input/cities.parquet
FILE_FORMAT          = (FORMAT_NAME = 'FF_PARQUET')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR             = 'ABORT_STATEMENT';
```

**Por qué estas dos cláusulas importan:**
- **`MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE`:** evita escribir un `SELECT $1:id::NUMBER, $1:name::VARCHAR...` propenso a errores. Como Parquet lleva los nombres de columna incrustados en su cabecera, Snowflake empareja cada columna automáticamente sin importar mayúsculas o minúsculas.
- **`ON_ERROR = 'ABORT_STATEMENT'`:** regla de calidad *fail-fast*; si una fila viene corrupta, preferimos detener la carga y enterarnos antes que meter datos a medias.

**✓ CHECKPOINT 2:** la consulta final de verificación devuelve **`148,061` filas en `CITIES`** y **`219` filas en `COUNTRY_ANNOTATION`**, y `DESC TASK TASK_REFRESH_CITIES_ES` muestra `state = suspended` (cero consumo ocioso).

---

### Hito 3 · Copiar datos de Snowflake a S3 y encapsularlo en un Procedure (`sql/03_exportar_snowflake_a_s3.sql`)

**Qué estás haciendo realmente:** cumplir el **Requisito 1 del taller** reutilizando exactamente el mismo Stage `@STG_S3_CITIES` en sentido inverso (*Snowflake → S3*), primero de forma directa con `COPY INTO` y después mediante un procedimiento parametrizable con captura de errores.

```sql
COPY INTO @STG_S3_CITIES/exports/cities_es.parquet
FROM (
    SELECT id, name, state_id, state_code, state_name,
           country_id, country_code, country_name,
           latitude, longitude, wikidataid
    FROM CITIES
    WHERE country_code = 'ES'
    ORDER BY id
)
FILE_FORMAT = (FORMAT_NAME = 'FF_PARQUET')
HEADER      = TRUE
SINGLE      = TRUE
OVERWRITE   = TRUE;
```

**Por qué cada opción al final importa:**
- **`HEADER = TRUE`:** en Parquet, esta opción es **crítica**; si la omites, Snowflake exporta las columnas bautizadas como `_COL_0`, `_COL_1`, `_COL_2` en lugar de `ID`, `NAME`, `COUNTRY_CODE`.
- **`SINGLE = TRUE`:** genera un único archivo limpio (`cities_es.parquet`) en vez de trocearlo en múltiples fragmentos con nombres aleatorios (`_0_0_0.snappy.parquet`). Funciona para descargas de hasta `5 GB`.
- **`OVERWRITE = TRUE`:** permite re-ejecutar el taller sin error por archivo preexistente (y utiliza el permiso `s3:DeleteObject` de nuestra política R/W).

El mismo script [`sql/03_exportar_snowflake_a_s3.sql`](../sql/03_exportar_snowflake_a_s3.sql) crea además `SP_EXPORT_CITIES_TO_S3(P_SOURCE_TABLE, P_COUNTRY_CODE, P_OUTPUT_FILE)` en **Snowflake SQL Scripting puro** (sin Python ni dependencias externas). Su bloque `EXCEPTION WHEN OTHER` registra cualquier fallo en `PIPELINE_ERROR_LOG` y ejecuta `RAISE` para que tanto la persona como el sistema de alertas del Capítulo 5 se enteren al instante.

**✓ CHECKPOINT 3:** `LIST @STG_S3_CITIES/exports/` muestra `cities_es.parquet` y `cities_es_sample.csv` directamente en tu bucket S3 (y también los verás en la consola web de AWS S3 bajo `cities-workshop/exports/`).

> [!NOTE]
> ### `UNBOXED` · Key Takeaways — Capítulo 4: Ingesta y exportación bidireccional
> - **Mismo Stage, dos direcciones:** `COPY INTO tabla FROM @STG` sube datos a Snowflake; `COPY INTO @STG FROM (SELECT ...)` los exporta a S3 sin duplicar configuraciones IAM.
> - **Dos seguros obligatorios con Parquet:** `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` al cargar y `HEADER = TRUE` + `SINGLE = TRUE` al exportar.
> - **Procedure ligero y auditable:** `SP_EXPORT_CITIES_TO_S3` sustituye cientos de líneas complejas por ~35 líneas de SQL estándar que dejan rastro automático en `PIPELINE_ERROR_LOG` cuando algo falla.

---

## Capítulo 5 · Parte 2 del taller: la torre de control y alertas por email (`sql/04` y `sql/05`)

En el mundo real, un pipeline que falla en silencio es peor que uno que ni siquiera existe: nadie se entera hasta que un informe de dirección sale vacío tres días después. La segunda parte de [`taller/enunciado-practica-snowflake-2.md`](../taller/enunciado-practica-snowflake-2.md) exige exactamente resolver eso: **vigilar Snowpipes, Tasks y Procedures, y avisar automáticamente por email**.

![Torre de Control de Alertas en Snowflake](../assets/diagrams/04-torre-control-alertas.svg)

### 5.1 Abrir la línea telefónica: correo verificado y `NOTIFICATION INTEGRATION`

Snowflake tiene un servicio nativo de envío de correos (`SYSTEM$SEND_EMAIL`), pero aplica una regla estricta anti-spam: **nunca enviará un correo a una dirección que no pertenezca a un usuario de tu cuenta y esté verificada manualmente en Snowsight**.

Antes de ejecutar [`sql/04_sistema_alertas_email.sql`](../sql/04_sistema_alertas_email.sql):
1. En Snowsight, abre tu perfil (esquina inferior izquierda) → **Profile → Email** y confirma que aparece el tic verde de correo verificado.
2. Sustituye `<TU_EMAIL_VERIFICADO>` por esa dirección exacta y ejecuta la integración y su prueba de humo:

```sql
CREATE OR REPLACE NOTIFICATION INTEGRATION NI_EMAIL_ALERTS
    TYPE               = EMAIL
    ENABLED            = TRUE
    ALLOWED_RECIPIENTS = ('<TU_EMAIL_VERIFICADO>');

CALL SYSTEM$SEND_EMAIL(
    'NI_EMAIL_ALERTS',
    '<TU_EMAIL_VERIFICADO>',
    '[Snowflake Lab] Prueba de conexion de alertas',
    'La integracion NI_EMAIL_ALERTS funciona correctamente.'
);
```

**Qué ocurre bajo el capó:** `NI_EMAIL_ALERTS` actúa como una **lista blanca oficial** gestionada por `ACCOUNTADMIN`. Aunque mañana un script mal configurado intente mandar correos a desconocidos, Snowflake bloquea cualquier destinatario fuera de `ALLOWED_RECIPIENTS`.

**✓ CHECKPOINT 4A:** `SYSTEM$SEND_EMAIL` devuelve `TRUE` y recibes el mensaje de prueba en tu bandeja (revisa *Spam* la primera vez).

---

### 5.2 Por qué `INFORMATION_SCHEMA` vence a `ACCOUNT_USAGE` (y por qué los Procedures necesitan su propia caja negra)

Snowflake guarda sus historiales internos en dos lugares que suelen confundirse:

| Fuente de metadatos | Retención | Latencia de actualización | Cuándo usarla |
| :--- | :---: | :---: | :--- |
| **`INFORMATION_SCHEMA`** (`TASK_HISTORY`, `COPY_HISTORY`) | 7–14 días | **Tiempo real (`~0 s`)** | **Alertas operativas y pruebas en vivo** (ves un fallo segundos después de ocurrir). |
| **`SNOWFLAKE.ACCOUNT_USAGE`** | 365 días | **45 min a 2 horas** | Auditorías históricas, informes mensuales y FinOps a largo plazo. |

Si conectáramos nuestra alerta a `ACCOUNT_USAGE`, provocarías un error en clase y tendrías que esperar hasta dos horas para ver llegar el correo. Por eso nuestra vista unificada `V_PIPELINE_FAILURES` consulta **`INFORMATION_SCHEMA`** en una ventana móvil de 15 minutos (`DATEADD('minute', -15, CURRENT_TIMESTAMP())`).

**Y aquí está el segundo detalle clave que suele pillar por sorpresa:**
- Para **Tasks**, Snowflake expone automáticamente `INFORMATION_SCHEMA.TASK_HISTORY` (`state = 'FAILED'`).
- Para **Snowpipes** (y cargas `COPY INTO`), expone `INFORMATION_SCHEMA.COPY_HISTORY` (`status IN ('LOAD_FAILED', 'PARTIALLY_LOADED')`).
- Para **Stored Procedures**, **no existe una vista nativa exclusiva `PROCEDURE_HISTORY` de fallos con formato uniforme**. Por eso añadimos `PIPELINE_ERROR_LOG`: cuando `SP_EXPORT_CITIES_TO_S3` salta a su bloque `EXCEPTION WHEN OTHER`, actúa como la **caja negra de un avión** dejando registrado `component_type`, `component_name`, `error_message` y `notified = FALSE`.

Con un único `UNION ALL`, [`sql/04_sistema_alertas_email.sql`](../sql/04_sistema_alertas_email.sql) junta los tres sensores en una sola vista (`V_PIPELINE_FAILURES`) que puedes consultar en cualquier momento con un simple `SELECT * FROM V_PIPELINE_FAILURES;`.

---

### 5.3 La alerta nativa (`CREATE ALERT`) y el seguro anti-spam

Una **`ALERT`** en Snowflake funciona como un guardia de seguridad que se despierta cada `N` minutos, mira por una mirilla (`IF (EXISTS (...))`) y, **solo si ve humo**, ejecuta la acción (`THEN BEGIN ... END;`):

```sql
CREATE OR REPLACE ALERT ALERT_PIPELINE_FAILURES
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = '15 MINUTE'
    IF (EXISTS (SELECT 1 FROM V_PIPELINE_FAILURES))
    THEN
    BEGIN
        LET v_resumen VARCHAR;

        SELECT LISTAGG(
            '[' || component_type || '] ' || component_name ||
            ' (' || TO_VARCHAR(error_ts) || '): ' || COALESCE(error_message, 'Sin detalle'),
            CHR(10)
        )
        INTO :v_resumen
        FROM V_PIPELINE_FAILURES;

        CALL SYSTEM$SEND_EMAIL(
            'NI_EMAIL_ALERTS',
            '<TU_EMAIL_VERIFICADO>',
            '[SNOWFLAKE ALERTA] Fallo detectado en pipeline CITIES',
            'Se detectaron los siguientes fallos recientes:' || CHR(10) || CHR(10) || :v_resumen
        );

        UPDATE PIPELINE_ERROR_LOG
        SET notified    = TRUE,
            notified_at = CURRENT_TIMESTAMP()
        WHERE notified = FALSE;
    END;
```

Fíjate en **tres seguros de diseño** dentro de esas 25 líneas:
1. **`LISTAGG(..., CHR(10))`:** si fallan tres procesos a la vez, agrupa todos los errores en **un solo correo ordenado** en lugar de bombardear tu bandeja con correos sueltos.
2. **`UPDATE PIPELINE_ERROR_LOG SET notified = TRUE`:** este seguro anti-spam se ejecuta *después* del envío. Sin él, un mismo error de Procedure seguiría apareciendo en `V_PIPELINE_FAILURES` cada 15 minutos indefinidamente.
3. **Estado inicial `SUSPENDED` + `EXECUTE ALERT`:** igual que las `TASK`, toda `ALERT` nace apagada para que no despierte tu `COMPUTE_WH` cada 15 minutos quemando créditos. Para probarla en clase no hace falta esperar ni activarla permanentemente: basta ejecutar `EXECUTE ALERT ALERT_PIPELINE_FAILURES;`.

---

### 5.4 Hito 5 · Pruebas controladas end-to-end y apagado de créditos (`sql/05_pruebas_verificacion.sql`)

Ejecuta [`sql/05_pruebas_verificacion.sql`](../sql/05_pruebas_verificacion.sql) **bloque por bloque** (no uses *Run All*, ya que las pruebas 2 y 3 provocan errores a propósito):

| Prueba | Qué provoca exactamente | Qué confirma el `✓ CHECKPOINT` |
| :--- | :--- | :--- |
| **Prueba 1 · Exportación OK** | `CALL SP_EXPORT_CITIES_TO_S3('CITIES', 'CO', 'cities_co.parquet')` | `LIST @STG_S3_CITIES/exports/` muestra `cities_co.parquet` subido a S3; `V_PIPELINE_FAILURES` sigue vacía. |
| **Prueba 2 · Fallo de Procedure** | `CALL SP_EXPORT_CITIES_TO_S3('TABLA_QUE_NO_EXISTE', 'ES', ...)` | Falla con error controlado, aparece la fila en `PIPELINE_ERROR_LOG` (`notified = FALSE`), y al lanzar `EXECUTE ALERT` llega el correo y `notified` pasa a `TRUE`. |
| **Prueba 3 · Fallo de Task** | `TASK_DEMO_FAIL` ejecuta `SELECT 1 / 0;` vía `EXECUTE TASK` | A los ~5 segundos `V_PIPELINE_FAILURES` muestra `[TASK] TASK_DEMO_FAIL: Division by zero`, y `EXECUTE ALERT` envía el segundo correo. |

> [!WARNING]
> **Higiene obligatoria al cerrar sesión en Snowsight:** ejecuta siempre el bloque final de `05_pruebas_verificacion.sql` (`DROP TASK TASK_DEMO_FAIL`, `ALTER TASK ... SUSPEND`, `ALTER ALERT ... SUSPEND` y `ALTER WAREHOUSE COMPUTE_WH SUSPEND`). Dejar una `ALERT` o `TASK` en `RESUME` cada 15 minutos en una cuenta académica de prueba despierta el Warehouse 96 veces al día sin que estés mirando.

> [!NOTE]
> ### `UNBOXED` · Key Takeaways — Capítulo 5: Torre de control y alertas por email
> - **Verificación obligatoria del destinatario:** `NI_EMAIL_ALERTS` solo envía correos a direcciones previamente verificadas en tu perfil de Snowsight.
> - **Tiempo real sin lag:** consultar `INFORMATION_SCHEMA` (`TASK_HISTORY` + `COPY_HISTORY`) junto a `PIPELINE_ERROR_LOG` en una vista única (`V_PIPELINE_FAILURES`) vigila las 3 piezas del enunciado sin esperar la latencia de `ACCOUNT_USAGE`.
> - **Observabilidad segura y barata:** `LISTAGG` consolida el aviso, `UPDATE notified = TRUE` evita spam repetitivo y `EXECUTE ALERT` permite demostrar todo en vivo manteniendo la alerta en `SUSPENDED` al terminar.

---

## Capítulo 6 · Primeros auxilios: errores reales traducidos a lenguaje humano

Aunque ya conozcas el nombre de cada herramienta de AWS y Snowflake, nadie nace con cinco años de cicatrices depurando fallos de nube. Cuando Snowsight devuelve un mensaje seco como `Access Denied` o `Invalid ExternalId`, suele esconder una causa física muy concreta. Esta guía traduce los **8 atascos reales** más frecuentes de este taller a español claro y a su solución en 1 minuto.

### 6.1 Diagnóstico rápido de los 8 fallos reales del taller

| Qué ves en pantalla | Qué está pasando realmente (en español claro) | Cómo arreglarlo en 1 minuto |
| :--- | :--- | :--- |
| `Error assuming AWS_ROLE` o fallo con `ExternalId` *(al usar `STORAGE INTEGRATION`)* | **El «santo y seña» en la puerta de AWS no coincide.** Cuando creas una `STORAGE INTEGRATION`, Snowflake inventa un usuario interno (`STORAGE_AWS_IAM_USER_ARN`) y un código secreto (`STORAGE_AWS_EXTERNAL_ID`) para avisarle a AWS que quien toca la puerta es realmente tu cuenta de Snowflake. Si ejecutas `CREATE OR REPLACE STORAGE INTEGRATION` otra vez, **Snowflake regenera ese código**, y AWS deja de reconocerlo. | Ejecuta `DESC STORAGE INTEGRATION SI_S3_CITIES;`, copia de nuevo los valores exactos de `STORAGE_AWS_IAM_USER_ARN` y `STORAGE_AWS_EXTERNAL_ID` y pégalos en la *Trust Policy* de tu rol en AWS IAM. |
| `Access Denied` al ejecutar `LIST @STG_S3_CITIES/input/` | **Tienes llave para tocar archivos, pero no permiso para mirar el escaparate del bucket.** O bien te faltó el Bloque 1 de [`pol-s3-snowflake-rw.json`](../aws/pol-s3-snowflake-rw.json) (`arn:aws:s3:::<bucket>` **sin** `/*` con `s3:ListBucket` + `s3:GetBucketLocation`), o el texto del prefijo en `Condition` (`cities-workshop/*`) tiene una mayúscula o un espacio distinto al de tu carpeta real en S3. | Compara carácter por carácter el nombre del bucket y el prefijo entre la URL del Stage y tu política IAM. Recuerda: en S3, `cities-workshop` y `Cities-Workshop` son dos rutas distintas. |
| `LIST` y `COPY INTO tabla` funcionan, pero `COPY INTO @STG_S3_CITIES/exports/...` da `Access Denied` | **Tu pase de aduana solo permite sacar mercancía, no depositarla.** El Bloque 2 de la política tiene `s3:GetObject`, pero le falta `s3:PutObject` (para subir el archivo exportado) o `s3:DeleteObject` (necesario cuando usas `OVERWRITE = TRUE` sobre un archivo que ya existía). | Asegúrate de que el Bloque 2 de [`aws/pol-s3-snowflake-rw.json`](../aws/pol-s3-snowflake-rw.json) incluye `s3:PutObject` y `s3:DeleteObject` sobre `arn:aws:s3:::<TU-BUCKET-S3>/cities-workshop/*`. |
| `Email address ... must be verified` o `Recipient not allowed` al llamar `SYSTEM$SEND_EMAIL` | **El portero anti-spam de Snowflake bloqueó el envío.** Snowflake jamás envía correos a direcciones que no hayan confirmado su propiedad dentro de la propia cuenta, ni a correos que no figuren en la lista blanca `ALLOWED_RECIPIENTS` de `NI_EMAIL_ALERTS`. | En Snowsight ve a tu perfil → **Email → Verify** (haz clic en el enlace que llega a tu bandeja). Luego recrea `NI_EMAIL_ALERTS` escribiendo ese correo exactamente igual (sin espacios ni mayúsculas distintas). |
| Creaste `TASK_REFRESH_CITIES_ES` o `ALERT_PIPELINE_FAILURES`, esperaste 15 minutos y **no pasó nada** | **No está roto: Snowflake las apaga al nacer para proteger tu tarjeta.** Por diseño, toda `TASK` y toda `ALERT` se crean en estado `SUSPENDED`. Si no las enciendes ni las lanzas manualmente, jamás se disparan. | Para probar en vivo sin esperar el reloj, lanza `EXECUTE TASK ...;` o `EXECUTE ALERT ALERT_PIPELINE_FAILURES;`. Si quieres programación automática, ejecuta `ALTER ... RESUME;` (y recuerda pausar con `SUSPEND` al cerrar). |
| El `.parquet` exportado a S3 aparece con columnas `_COL_0`, `_COL_1`, `_COL_2` | **Mandaste cajas sin etiqueta.** En `COPY INTO @stage` con formato Parquet, si omites `HEADER = TRUE`, Snowflake guarda los valores pero descarta los nombres de las columnas y las numera automáticamente. | Incluye siempre `HEADER = TRUE` (y `SINGLE = TRUE` si quieres un solo archivo limpio) en tu sentencia de exportación de [`sql/03_exportar_snowflake_a_s3.sql`](../sql/03_exportar_snowflake_a_s3.sql). |
| `SYSTEM$STREAM_HAS_DATA('STREAM_CITIES_NEW')` siempre devuelve `TRUE` aunque la Task ya corrió | **El marcapáginas nunca avanzó de página.** Es un despiste muy común en clase: un Stream solo avanza su *offset* cuando una sentencia DML (`INSERT`, `MERGE`, `DELETE`) lee **directamente desde el Stream** (`FROM STREAM_CITIES_NEW`). Si la Task lee desde la tabla base (`FROM CITIES`), las filas siguen pendientes en el Stream eternamente. | Comprueba que el `INSERT INTO T_CITIES_ES SELECT ...` dentro de tu Task apunta a `FROM STREAM_CITIES_NEW` (como en [`sql/02_ingesta_y_objetos_base.sql`](../sql/02_ingesta_y_objetos_base.sql)) y no a `FROM CITIES`. |
| Al convertir `cities.csv` a Parquet desaparecen 48 códigos de país (`NULL`) | **El falso nulo de Namibia.** El código ISO-2 de Namibia es `'NA'`, y por defecto herramientas como `pandas.read_csv()` interpretan cualquier texto `'NA'` como dato faltante (`NaN`/`NULL`). | Al convertir CSVs geográficos con `pandas`, pasa siempre `keep_default_na=False, na_values=[""]`. En los `.parquet` incluidos en [`data/`](../data/) esto ya viene corregido (`48` filas de `'NA'` intactas). |

### 6.2 Semáforo de criterio práctico: dónde invertir tu energía

| Nivel | Qué entra aquí | Por qué importa |
| :---: | :--- | :--- |
| 🔴 **Innegociable** | Nunca subir `AWS_KEY_ID`/`AWS_SECRET_KEY` ni correos personales a Git; pausar (`SUSPEND`) Tasks, Alerts y Warehouse al terminar; verificar los dos `Statement` en IAM. | Evita filtraciones de cuenta AWS, facturas sorpresa de créditos y el 80% de bloqueos del taller. |
| 🟡 **Conviene saber** | Diferencia de latencia entre `INFORMATION_SCHEMA` y `ACCOUNT_USAGE`; `HEADER = TRUE` en Parquet; no envolver `country_code` en `UPPER()` al filtrar; `notified = TRUE` contra spam. | Te diferencia de quien solo copia SQL: sabes explicar al profesor o en entrevista *por qué* el diseño funciona así. |
| 🟢 **Delegable al script** | Sintaxis exacta de `CREATE FILE FORMAT`, formato de fecha de `DATEADD`, construcción del `LISTAGG` o conversión CSV → Parquet. | Ya está probado y listo en [`sql/`](../sql/); lo reutilizas o dejas que un agente lo ejecute mientras tú auditas los checkpoints. |

> [!NOTE]
> ### `UNBOXED` · Key Takeaways — Capítulo 6: Primeros auxilios
> - **Casi todos los `Access Denied` de S3 tienen firma clara:** si falla `LIST`, mira el Bloque 1 (bucket sin `/*` y `Condition`); si falla exportar, mira `s3:PutObject`/`s3:DeleteObject` en el Bloque 2.
> - **Tres silencios típicos de Snowflake que confunden a cualquiera:** correo sin verificar en Snowsight, `TASK`/`ALERT` nacidas en `SUSPENDED` y Streams cuyo marcapáginas no avanza si lees la tabla base.
> - **Regla FinOps de oro:** el bloque final de `SUSPEND` en [`sql/05_pruebas_verificacion.sql`](../sql/05_pruebas_verificacion.sql) no es opcional — es el interruptor que protege tus créditos.

---

## Capítulo 7 · Buenas prácticas de producción y oportunidades de negocio

En este repositorio simplificamos la arquitectura a propósito (1 usuario IAM, 1 política R/W, claves temporales y rol `ACCOUNTADMIN`) para aprender el circuito completo sin fricción. En una empresa real —o en una defensa ante profesores y evaluadores técnicos— lo más valioso es **saber exactamente qué cambiarías mañana para pasar esto a producción y qué valor de negocio desbloquea**.

### 7.1 Del atajo de taller a una arquitectura lista para producción

![Evolución de Modelo de Taller a Producción](../assets/diagrams/05-taller-vs-produccion.svg)

| Dimensión | Atajo en este taller | Estándar obligatorio en producción | Riesgo real que elimina |
| :--- | :--- | :--- | :--- |
| **Autenticación AWS ↔ Snowflake** | Claves estáticas (`AWS_KEY_ID` / `AWS_SECRET_KEY`) en el Stage. | **`STORAGE INTEGRATION` + `IAM Role` + `sts:ExternalId`** (plantilla lista en [`aws/production-reference/trust-policy-storage-integration.json`](../aws/production-reference/trust-policy-storage-integration.json)). | Cero credenciales permanentes que puedan filtrarse en capturas, historiales de consultas o repositorios; AWS emite tokens temporales vía STS. |
| **Principio de Mínimo Privilegio en S3** | 1 política R/W + 1 único Stage (`@STG_S3_CITIES`). | **2 políticas y 2 Stages separados:** `STG_S3_INGEST_RO` (`ListBucket` + `GetObject` solo en `input/*`) y `STG_S3_EXPORT_RW` (`PutObject` solo en `exports/*`). | Un fallo o script mal escrito durante la ingesta jamás puede sobrescribir o borrar los datos crudos históricos. |
| **Gobierno RBAC en Snowflake** | Todo ejecutado con `ACCOUNTADMIN`. | **Rol funcional dedicado** (`CITIES_PIPELINE_ROLE`) con permisos mínimos (`USAGE` en Warehouse/DB/Schema, `EXECUTE TASK`, `EXECUTE ALERT`). | Evita que un error humano o un agente automatizado pueda modificar usuarios, facturación o políticas de toda la cuenta. |
| **Cifrado y Calidad de Salida** | Parquet Snappy + validación básica en SQL. | **SSE-KMS** en el bucket S3 (`kms:Decrypt` / `kms:GenerateDataKey`) + validación de contrato de columnas (*schema drift*) y huella `SHA-256` antes de publicar archivos hacia terceros. | Garantiza cumplimiento normativo y evita entregar ficheros duplicados o con columnas rotas a clientes externos. |

### 7.2 Oportunidades de negocio reales con este mismo patrón

Aunque el taller use un catálogo de ciudades, el patrón **Amazon S3 ↔ Snowflake en Parquet + Observabilidad por Alertas** es el esqueleto de casos de negocio de alto impacto:

1. **Entrega automatizada de datos a socios, reguladores o ERPs (*Outbound Data Feeds*):** muchas empresas calculan cierres diarios en Snowflake (riesgo, inventario, conciliación financiera) y depositan el resultado en un bucket S3 compartido en Parquet/CSV mediante un `COPY INTO @stage` encapsulado en Procedure + Task. Con `V_PIPELINE_FAILURES`, el equipo sabe en minutos si el envío de las 06:00 falló antes de que llame el cliente.
2. **Eliminación de costes de copia con *Zero-Copy Data Sharing*:** cuando el socio o departamento destino también opera en Snowflake, el siguiente salto de valor es **no exportar archivos a S3 en absoluto**, sino compartir una `SECURE VIEW` en tiempo real sin duplicar gigabytes ni pagar costes de transferencia (*cloud egress*).
3. **FinOps proactivo (alertas de consumo antes de la factura):** el mismo binomio `NOTIFICATION INTEGRATION` + `CREATE ALERT` (complementado con *Resource Monitors*) permite avisar por email cuando un Warehouse supera un umbral diario de créditos o cuando una consulta lleva más de `X` minutos bloqueada, protegiendo el presupuesto del equipo de datos.
4. **Trazabilidad y auditoría para sectores regulados:** combinar una bitácora estructurada (`PIPELINE_ERROR_LOG`) con la retención anual de `SNOWFLAKE.ACCOUNT_USAGE` convierte un pipeline académico en un proceso auditable donde queda evidencia exacta de qué se exportó, quién lo ejecutó y qué incidencias fueron atendidas.

> [!NOTE]
> ### `UNBOXED` · Key Takeaways — Capítulo 7: Producción y negocio
> - **El código de negocio apenas cambia al pasar a producción:** sustituyes `CREDENTIALS` por `STORAGE_INTEGRATION`, separas el Stage en lectura (`RO`) vs. escritura (`RW`) y cambias `ACCOUNTADMIN` por un rol dedicado.
> - **Mínimo privilegio es un cinturón de seguridad, no burocracia:** separa el permiso de leer el histórico del permiso de escribir salidas para acotar el radio de daño ante cualquier fallo.
> - **Mismo patrón, alto impacto empresarial:** esta arquitectura resuelve entregas diarias a clientes/BI, alertas FinOps de costes y trazabilidad auditable sin añadir servidores externos.

---

## Capítulo 8 · Glosario bilingüe (Aprendizaje/Negocio ↔ Tecnología)

| Término técnico | Traducción clara en el contexto de este proyecto |
| :--- | :--- |
| **`ACCOUNT_USAGE`** | Archivo histórico de Snowflake (guarda 365 días de actividad, pero tarda de 45 min a 2 horas en actualizarse). |
| **`ALERT`** | Guardia automático de Snowflake que evalúa una condición (`IF EXISTS`) cada cierto tiempo y ejecuta una acción (como enviar email) solo si detecta un fallo. |
| **`ARN`** *(Amazon Resource Name)* | Dirección única e inequívoca de cualquier recurso en AWS (un bucket S3, una carpeta `/*` o un rol IAM). |
| **`CLUSTER BY`** | Ordenación física interna de las micro-particiones de una tabla por una columna clave (`country_code`) para acelerar filtros. |
| **`COPY INTO`** | Comando bidireccional de carga/descarga masiva: `COPY INTO tabla FROM @stage` ingesta; `COPY INTO @stage FROM (...)` exporta a S3. |
| **`External Stage`** | Puntero nombrado dentro de Snowflake (`@STG_S3_CITIES`) que enlaza directamente con una ruta de un bucket S3 externo. |
| **`ExternalId`** | Código secreto generado por Snowflake al crear una `STORAGE INTEGRATION` para demostrar a AWS que la solicitud `sts:AssumeRole` es legítima. |
| **`File Format`** | Plantilla reutilizable (`FF_PARQUET`, `FF_CSV_EXPORT`) que define cómo leer o escribir archivos (tipo, compresión, separadores). |
| **`IAM Policy` / `Role` / `User`** | En AWS: la **Política** es el documento JSON de permisos; el **Usuario** es una identidad con claves fijas (atajo de taller); el **Rol** es una identidad sin claves fijas asumida temporalmente (producción). |
| **`Implicit Deny`** | Regla base de AWS IAM: todo lo que no está explícitamente permitido en una política queda bloqueado automáticamente. |
| **`INFORMATION_SCHEMA`** | Vistas de metadatos en tiempo real (`~0` latencia) sobre Tasks, copias y alertas recientes; ideal para alertas inmediatas. |
| **`Micro-partition Pruning`** | Capacidad de Snowflake de saltarse bloques enteros de datos que no cumplen tu `WHERE`, ahorrando tiempo y créditos (se rompe si aplicas `UPPER()` a la columna clusterizada). |
| **`Notification Integration`** | Canal autorizado de Snowflake (`NI_EMAIL_ALERTS`) con lista blanca de correos verificados para usar `SYSTEM$SEND_EMAIL`. |
| **`Parquet` (`Snappy`)** | Formato columnar comprimido que guarda los nombres y tipos de columna dentro del archivo; en `cities` redujo el peso un `-55%` frente a CSV. |
| **`Snowpipe`** | Servicio *serverless* que ingesta automáticamente en una tabla cada archivo nuevo depositado en S3 al recibir un evento SQS. |
| **`Storage Integration`** | Objeto gobernado de Snowflake que conecta con S3 mediante un `IAM Role` sin almacenar claves AWS secretas en los scripts. |
| **`Stored Procedure`** | Rutina reutilizable parametrizable (`SP_EXPORT_CITIES_TO_S3`) capaz de ejecutar SQL dinámico y capturar errores con `EXCEPTION WHEN OTHER`. |
| **`Stream` (CDC)** | Marcapáginas sobre una tabla (`STREAM_CITIES_NEW`) que registra únicamente las filas nuevas o modificadas pendientes de procesar. |
| **`Task`** | Planificador nativo de Snowflake que ejecuta SQL por reloj (`SCHEDULE`) o condición (`WHEN SYSTEM$STREAM_HAS_DATA`); nace siempre `SUSPENDED`. |
| **`Transient Table`** | Tabla física sin *Fail-safe* ni *Time Travel* prolongado; ideal para resultados intermedios fáciles de regenerar a menor coste. |
| **`Virtual Warehouse`** | Motor de cómputo elástico (`COMPUTE_WH`) independiente del almacenamiento; solo cobra créditos mientras está activo. |
| **`Zero-Copy Clone`** | Copia instantánea de una tabla (`CLONE`) creada por metadatos que no duplica almacenamiento mientras no cambies filas. |

---

<p align="center">
  <a href="../README.md">← Resumen Ejecutivo (README)</a> ·
  <a href="../taller/enunciado-practica-snowflake-2.md">Enunciado del Taller</a> ·
  <strong>Documentación Zero-Black-Box (ES)</strong> ·
  <a href="https://seb-glz22.github.io/snowflake-s3-pipeline-alerts/">Guía Interactiva Web</a>
</p>



