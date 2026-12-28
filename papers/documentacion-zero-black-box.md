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

