/* ============================================================================
   02_ingesta_y_objetos_base.sql
   ----------------------------------------------------------------------------
   Paso 2: Cargar el dataset cities (.parquet) desde S3 en Snowflake y crear
   los objetos fundamentales trabajados en clase:
     - Tablas + Clusterizacion (CLUSTER BY)
     - COPY INTO desde Parquet (MATCH_BY_COLUMN_NAME)
     - View, Transient Table y Zero-Copy Clone
     - Snowpipe (ingesta automatica), Stream (CDC) y Task (automatizacion)
   ============================================================================ */

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SNOWFLAKE_S3_LAB;
USE SCHEMA   CITIES_PIPELINE;

-- ============================================================================
-- 1. TABLAS BASE Y CARGA DESDE PARQUET (S3 -> SNOWFLAKE)
-- ============================================================================
CREATE OR REPLACE TABLE CITIES (
    id           NUMBER(38,0),
    name         VARCHAR,
    state_id     NUMBER(38,0),
    state_code   VARCHAR,
    state_name   VARCHAR,
    country_id   NUMBER(38,0),
    country_code VARCHAR,
    country_name VARCHAR,
    latitude     FLOAT,
    longitude    FLOAT,
    wikidataid   VARCHAR
)
CLUSTER BY (country_code);

CREATE OR REPLACE TABLE COUNTRY_ANNOTATION (
    code      VARCHAR,
    name      VARCHAR,
    continent VARCHAR,
    languages VARCHAR
);

COPY INTO CITIES
FROM @STG_S3_CITIES/input/cities.parquet
FILE_FORMAT          = (FORMAT_NAME = 'FF_PARQUET')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR             = 'ABORT_STATEMENT';

COPY INTO COUNTRY_ANNOTATION
FROM @STG_S3_CITIES/input/country_annotation.parquet
FILE_FORMAT          = (FORMAT_NAME = 'FF_PARQUET')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR             = 'ABORT_STATEMENT';

-- Checkpoint: 148,061 filas en CITIES y 219 filas en COUNTRY_ANNOTATION
SELECT 'CITIES' AS tabla, COUNT(*) AS filas FROM CITIES
UNION ALL
SELECT 'COUNTRY_ANNOTATION' AS tabla, COUNT(*) AS filas FROM COUNTRY_ANNOTATION;

-- ============================================================================
-- 2. VISTA ENRIQUECIDA, TABLA TRANSIENT Y CLONADO ZERO-COPY
-- ============================================================================
CREATE OR REPLACE VIEW V_CITIES_ENRICHED AS
SELECT
    c.id,
    c.name         AS city_name,
    c.state_name,
    c.country_code,
    c.country_name,
    c.latitude,
    c.longitude,
    ca.continent,
    ca.languages
FROM CITIES AS c
LEFT JOIN COUNTRY_ANNOTATION AS ca
    ON LOWER(c.country_code) = LOWER(ca.code);

-- Tabla transitoria (sin Fail-safe ni Time Travel largo -> menor coste)
CREATE OR REPLACE TRANSIENT TABLE T_CITIES_ES AS
SELECT *
FROM V_CITIES_ENRICHED
WHERE country_code = 'ES';

-- Clon instantaneo sin duplicar almacenamiento (Zero-Copy Clone)
CREATE OR REPLACE TABLE CITIES_BACKUP_CLONE
    CLONE CITIES;

-- ============================================================================
-- 3. SNOWPIPE (INGESTA CONTINUA PARA NUEVOS PARQUET EN S3)
-- ============================================================================
-- Para auto-ingesta real, configura el Event Notification de S3 apuntando al
-- notification_channel devuelto por DESC PIPE PIPE_CITIES_PARQUET.
CREATE OR REPLACE PIPE PIPE_CITIES_PARQUET
    AUTO_INGEST = TRUE
AS
COPY INTO CITIES
FROM @STG_S3_CITIES/input/
FILE_FORMAT          = (FORMAT_NAME = 'FF_PARQUET')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

DESC PIPE PIPE_CITIES_PARQUET;
SELECT SYSTEM$PIPE_STATUS('PIPE_CITIES_PARQUET');

-- ============================================================================
-- 4. STREAM (DETECCION DE CAMBIOS) + TASK (ACTUALIZACION INCREMENTAL)
-- ============================================================================
CREATE OR REPLACE STREAM STREAM_CITIES_NEW
    ON TABLE CITIES
    APPEND_ONLY = TRUE;

-- La Task nace en estado SUSPENDED para evitar consumo de creditos innecesario
CREATE OR REPLACE TASK TASK_REFRESH_CITIES_ES
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = '60 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('STREAM_CITIES_NEW')
AS
INSERT INTO T_CITIES_ES
SELECT
    s.id,
    s.name AS city_name,
    s.state_name,
    s.country_code,
    s.country_name,
    s.latitude,
    s.longitude,
    ca.continent,
    ca.languages
FROM STREAM_CITIES_NEW AS s
LEFT JOIN COUNTRY_ANNOTATION AS ca
    ON LOWER(s.country_code) = LOWER(ca.code)
WHERE s.country_code = 'ES';

-- Comprobar estado (SUSPENDED por defecto)
DESC TASK TASK_REFRESH_CITIES_ES;
-- Para activarla: ALTER TASK TASK_REFRESH_CITIES_ES RESUME;
-- Para pausarla:  ALTER TASK TASK_REFRESH_CITIES_ES SUSPEND;
