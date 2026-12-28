/* ============================================================================
   01_setup_y_stage_s3.sql
   ----------------------------------------------------------------------------
   Paso 1: Crear base de datos, esquema, formatos de archivo (Parquet y CSV)
   y UN UNICO External Stage de lectura/escritura hacia Amazon S3.

   Antes de ejecutar:
     1. Sube data/cities.parquet y data/country_annotation.parquet a tu bucket:
          s3://<TU-BUCKET-S3>/cities-workshop/input/cities.parquet
          s3://<TU-BUCKET-S3>/cities-workshop/input/country_annotation.parquet
     2. Crea 1 usuario IAM en AWS y adjuntale aws/pol-s3-snowflake-rw.json.
     3. Sustituye <TU-BUCKET-S3>, <TU_AWS_KEY_ID> y <TU_AWS_SECRET_KEY>.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;

-- 1. Base de datos y esquema del taller
CREATE DATABASE IF NOT EXISTS SNOWFLAKE_S3_LAB;
CREATE SCHEMA   IF NOT EXISTS SNOWFLAKE_S3_LAB.CITIES_PIPELINE;

USE DATABASE SNOWFLAKE_S3_LAB;
USE SCHEMA   CITIES_PIPELINE;

-- 2. File Formats (Parquet principal + CSV opcional para exportacion legible)
CREATE OR REPLACE FILE FORMAT FF_PARQUET
    TYPE        = PARQUET
    COMPRESSION = SNAPPY;

CREATE OR REPLACE FILE FORMAT FF_CSV_EXPORT
    TYPE                         = CSV
    COMPRESSION                  = NONE
    FIELD_DELIMITER              = ','
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF                      = ('');

-- 3. Unico External Stage de Lectura/Escritura (modelo simplificado de taller)
--    Sirve tanto para cargar input/*.parquet como para exportar a exports/*.
--    NOTA DE SEGURIDAD: En produccion, sustituye CREDENTIALS por una
--    STORAGE INTEGRATION + IAM Role (ver bloque comentado mas abajo).
CREATE OR REPLACE STAGE STG_S3_CITIES
    URL = 's3://<TU-BUCKET-S3>/cities-workshop/'
    CREDENTIALS = (
        AWS_KEY_ID     = '<TU_AWS_KEY_ID>'
        AWS_SECRET_KEY = '<TU_AWS_SECRET_KEY>'
    )
    FILE_FORMAT = FF_PARQUET
    DIRECTORY   = (ENABLE = TRUE);

-- 4. Checkpoint: confirmar que Snowflake ve los dos .parquet en S3
LIST @STG_S3_CITIES/input/;


/* ----------------------------------------------------------------------------
   ALTERNATIVA PRODUCTIVA (Sin claves estaticas — recomendada fuera del taller)
   ----------------------------------------------------------------------------
   CREATE OR REPLACE STORAGE INTEGRATION SI_S3_CITIES
       TYPE                      = EXTERNAL_STAGE
       STORAGE_PROVIDER          = 'S3'
       ENABLED                   = TRUE
       STORAGE_AWS_ROLE_ARN      = 'arn:aws:iam::<TU_AWS_ACCOUNT_ID>:role/snowflake-cities-role'
       STORAGE_ALLOWED_LOCATIONS = ('s3://<TU-BUCKET-S3>/cities-workshop/');

   -- Copiar STORAGE_AWS_IAM_USER_ARN y STORAGE_AWS_EXTERNAL_ID en
   -- aws/production-reference/trust-policy-storage-integration.json:
   DESC STORAGE INTEGRATION SI_S3_CITIES;

   CREATE OR REPLACE STAGE STG_S3_CITIES
       STORAGE_INTEGRATION = SI_S3_CITIES
       URL                 = 's3://<TU-BUCKET-S3>/cities-workshop/'
       FILE_FORMAT         = FF_PARQUET
       DIRECTORY           = (ENABLE = TRUE);
   ---------------------------------------------------------------------------- */
