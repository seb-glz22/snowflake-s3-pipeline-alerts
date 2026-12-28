/* ============================================================================
   04_sistema_alertas_email.sql
   ----------------------------------------------------------------------------
   Requisitos 2 y 3 del taller:
     - Crear un sistema de alertas para cuando Snowpipes, Tasks o Procedures
       fallen dentro de Snowflake.
     - Notificar automaticamente por email.

   Antes de ejecutar:
     1. Verifica tu correo en Snowsight (Profile -> Email -> Verify).
     2. Sustituye <TU_EMAIL_VERIFICADO> por ese correo exacto en las 3 lineas
        marcadas mas abajo.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SNOWFLAKE_S3_LAB;
USE SCHEMA   CITIES_PIPELINE;

-- ============================================================================
-- 1. INTEGRACION DE NOTIFICACIONES POR EMAIL
-- ============================================================================
CREATE OR REPLACE NOTIFICATION INTEGRATION NI_EMAIL_ALERTS
    TYPE               = EMAIL
    ENABLED            = TRUE
    ALLOWED_RECIPIENTS = ('<TU_EMAIL_VERIFICADO>');

-- Prueba rapida de correo (debe devolver TRUE y llegar a tu bandeja)
CALL SYSTEM$SEND_EMAIL(
    'NI_EMAIL_ALERTS',
    '<TU_EMAIL_VERIFICADO>',
    '[Snowflake Lab] Prueba de conexion de alertas',
    'La integracion NI_EMAIL_ALERTS funciona correctamente.'
);

-- ============================================================================
-- 2. BITACORA DE ERRORES DE PROCEDIMIENTOS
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

-- ============================================================================
-- 3. VISTA UNIFICADA DE FALLOS (TASKS + SNOWPIPES + PROCEDURES)
--    Revisa en tiempo real los ultimos 15 minutos sin latencia de ACCOUNT_USAGE.
-- ============================================================================
CREATE OR REPLACE VIEW V_PIPELINE_FAILURES AS
-- 3A. Tasks fallidas
SELECT
    'TASK'         AS component_type,
    name           AS component_name,
    completed_time AS error_ts,
    error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('minute', -15, CURRENT_TIMESTAMP()),
    RESULT_LIMIT               => 100
))
WHERE state = 'FAILED'

UNION ALL

-- 3B. Snowpipes (y cargas COPY) fallidos sobre CITIES
SELECT
    'PIPE'                      AS component_type,
    COALESCE(pipe_name, 'COPY') AS component_name,
    last_load_time              AS error_ts,
    first_error_message         AS error_message
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'SNOWFLAKE_S3_LAB.CITIES_PIPELINE.CITIES',
    START_TIME => DATEADD('minute', -15, CURRENT_TIMESTAMP())
))
WHERE status IN ('LOAD_FAILED', 'PARTIALLY_LOADED')

UNION ALL

-- 3C. Stored Procedures fallidos pendientes de notificacion
SELECT
    component_type,
    component_name,
    error_ts,
    error_message
FROM PIPELINE_ERROR_LOG
WHERE notified = FALSE;

-- ============================================================================
-- 4. ALERTA NATIVA DE SNOWFLAKE CON ENVIO AUTOMATICO DE EMAIL
--    Nace en estado SUSPENDED para proteger creditos; activala solo al probar
--    o en produccion.
-- ============================================================================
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

        -- Marca los errores de Procedure como notificados para no repetir avisos
        UPDATE PIPELINE_ERROR_LOG
        SET notified    = TRUE,
            notified_at = CURRENT_TIMESTAMP()
        WHERE notified = FALSE;
    END;

-- Comprobar estado (SUSPENDED por defecto)
SHOW ALERTS LIKE 'ALERT_PIPELINE_FAILURES';

-- Prueba manual inmediata sin esperar 15 minutos:
-- EXECUTE ALERT ALERT_PIPELINE_FAILURES;

-- Activar programacion automatica / Pausar para ahorrar creditos:
-- ALTER ALERT ALERT_PIPELINE_FAILURES RESUME;
-- ALTER ALERT ALERT_PIPELINE_FAILURES SUSPEND;
