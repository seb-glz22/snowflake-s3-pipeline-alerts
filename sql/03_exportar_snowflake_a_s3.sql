/* ============================================================================
   03_exportar_snowflake_a_s3.sql
   ----------------------------------------------------------------------------
   Requisito 1 del taller: Copiar datos desde una tabla de Snowflake a un
   bucket de Amazon S3 reutilizando el mismo Stage R/W (@STG_S3_CITIES).

   Incluye:
     A) Exportacion directa con COPY INTO (formato Parquet y formato CSV).
     B) Procedimiento almacenado simple en SQL (SP_EXPORT_CITIES_TO_S3)
        parametrizable por pais, con captura de errores y registro en log.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SNOWFLAKE_S3_LAB;
USE SCHEMA   CITIES_PIPELINE;

-- ============================================================================
-- A) EXPORTACION DIRECTA (SNOWFLAKE -> S3)
-- ============================================================================

-- A1. Exportar a S3 en formato Parquet (con nombres de columna reales)
COPY INTO @STG_S3_CITIES/exports/cities_es.parquet
FROM (
    SELECT
        id, name, state_id, state_code, state_name,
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

-- A2. Exportar a S3 en formato CSV legible (opcional, util para inspeccion rapida)
COPY INTO @STG_S3_CITIES/exports/cities_es_sample.csv
FROM (
    SELECT
        id, name, state_name, country_code, country_name, latitude, longitude
    FROM CITIES
    WHERE country_code = 'ES'
    ORDER BY id
    LIMIT 100
)
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_EXPORT')
HEADER      = TRUE
SINGLE      = TRUE
OVERWRITE   = TRUE;

-- Checkpoint: confirmar que ambos archivos aparecen en S3
LIST @STG_S3_CITIES/exports/;

-- ============================================================================
-- B) PROCEDIMIENTO SIMPLE DE EXPORTACION CON CAPTURA DE ERRORES
--    (Ejecuta primero 04_sistema_alertas_email.sql para tener PIPELINE_ERROR_LOG
--     y NI_EMAIL_ALERTS creados, o crea la tabla de errores antes de llamarlo.)
-- ============================================================================
CREATE TABLE IF NOT EXISTS PIPELINE_ERROR_LOG (
    error_id       NUMBER AUTOINCREMENT PRIMARY KEY,
    error_ts       TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    component_type VARCHAR(30)   NOT NULL,   -- 'PROCEDURE' | 'TASK' | 'PIPE'
    component_name VARCHAR(120)  NOT NULL,
    error_message  VARCHAR(4000) NOT NULL,
    executed_by    VARCHAR(120)  DEFAULT CURRENT_USER(),
    notified       BOOLEAN       DEFAULT FALSE,
    notified_at    TIMESTAMP_LTZ
);

CREATE OR REPLACE PROCEDURE SP_EXPORT_CITIES_TO_S3(
    P_SOURCE_TABLE VARCHAR,
    P_COUNTRY_CODE VARCHAR,
    P_OUTPUT_FILE  VARCHAR
)
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_country VARCHAR;
    v_sql     VARCHAR;
    v_err_msg VARCHAR;
BEGIN
    v_country := UPPER(TRIM(:P_COUNTRY_CODE));

    -- Construye y ejecuta COPY INTO desde la tabla indicada hacia S3 en Parquet
    v_sql := 'COPY INTO @STG_S3_CITIES/exports/' || :P_OUTPUT_FILE || ' ' ||
             'FROM (SELECT id, name, state_id, state_code, state_name, ' ||
             'country_id, country_code, country_name, latitude, longitude, wikidataid ' ||
             'FROM ' || :P_SOURCE_TABLE || ' ' ||
             'WHERE country_code = ''' || :v_country || ''' ORDER BY id) ' ||
             'FILE_FORMAT = (FORMAT_NAME = ''FF_PARQUET'') ' ||
             'HEADER = TRUE SINGLE = TRUE OVERWRITE = TRUE';

    EXECUTE IMMEDIATE :v_sql;

    RETURN 'OK: exportado ' || :P_OUTPUT_FILE || ' (' || :v_country || ') a @STG_S3_CITIES/exports/';

EXCEPTION
    WHEN OTHER THEN
        v_err_msg := 'SQLCODE=' || SQLCODE || ' | ' || SQLERRM;

        INSERT INTO PIPELINE_ERROR_LOG (component_type, component_name, error_message)
        VALUES ('PROCEDURE', 'SP_EXPORT_CITIES_TO_S3', :v_err_msg);

        -- Propaga el error para que el usuario, agente o Task tambien lo detecten
        RAISE;
END;
$$;
