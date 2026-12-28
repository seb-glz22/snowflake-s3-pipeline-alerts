/* ============================================================================
   05_pruebas_verificacion.sql
   ----------------------------------------------------------------------------
   Pruebas controladas end-to-end para validar el taller completo y capturar
   evidencias en Snowsight (ejecuta bloque por bloque, NO con "Run All", ya
   que las pruebas 2 y 3 provocan errores intencionados).
   ============================================================================ */

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SNOWFLAKE_S3_LAB;
USE SCHEMA   CITIES_PIPELINE;

-- ============================================================================
-- PRUEBA 1: Exportacion exitosa Snowflake -> S3 mediante Procedure
-- ============================================================================
CALL SP_EXPORT_CITIES_TO_S3('CITIES', 'CO', 'cities_co.parquet');

-- Checkpoint 1: cities_co.parquet debe aparecer en S3
LIST @STG_S3_CITIES/exports/;

-- ============================================================================
-- PRUEBA 2: Fallo controlado en Stored Procedure -> Log + Alerta por Email
--           (apunta a una tabla inexistente para disparar EXCEPTION)
-- ============================================================================
CALL SP_EXPORT_CITIES_TO_S3('TABLA_QUE_NO_EXISTE', 'ES', 'cities_error.parquet');

-- Verificar que el error se registro en PIPELINE_ERROR_LOG y aparece en la vista
SELECT * FROM PIPELINE_ERROR_LOG ORDER BY error_ts DESC LIMIT 5;
SELECT * FROM V_PIPELINE_FAILURES;

-- Disparar la alerta manualmente -> debe enviar el email y marcar notified = TRUE
EXECUTE ALERT ALERT_PIPELINE_FAILURES;

-- Confirmar historial de alertas y que el error quedo notificado
SELECT name, state, condition_query, scheduled_time, completed_time, error_message
FROM TABLE(INFORMATION_SCHEMA.ALERT_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('hour', -1, CURRENT_TIMESTAMP())
))
ORDER BY scheduled_time DESC
LIMIT 5;

-- ============================================================================
-- PRUEBA 3: Fallo controlado en Task -> Detectado por V_PIPELINE_FAILURES
-- ============================================================================
CREATE OR REPLACE TASK TASK_DEMO_FAIL
    WAREHOUSE = COMPUTE_WH
AS
SELECT 1 / 0;   -- Provoca error controlado de division por cero

-- Ejecuta manualmente la Task fallida (no requiere RESUME)
EXECUTE TASK TASK_DEMO_FAIL;

-- Espera ~5 segundos y comprueba que V_PIPELINE_FAILURES detecta la Task fallida
SELECT * FROM V_PIPELINE_FAILURES;

-- Dispara de nuevo la alerta para recibir el correo con el fallo de la Task
EXECUTE ALERT ALERT_PIPELINE_FAILURES;

-- ============================================================================
-- LIMPIEZA Y CONTROL DE COSTES (OBLIGATORIO AL TERMINAR LA PRACTICA)
-- ============================================================================
DROP TASK IF EXISTS TASK_DEMO_FAIL;
ALTER TASK  IF EXISTS TASK_REFRESH_CITIES_ES SUSPEND;
ALTER ALERT IF EXISTS ALERT_PIPELINE_FAILURES SUSPEND;
ALTER WAREHOUSE COMPUTE_WH SUSPEND;
