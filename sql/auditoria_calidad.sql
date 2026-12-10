-- ============================================================================
-- Bloque 1: Integridad y Capa de Cuarentena en Batch
-- Archivo: sql/auditoria_calidad.sql
-- ============================================================================

-- 1. Cargar el dataset raw desde HDFS como vista temporal
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
    path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
    header 'true',
    inferSchema 'true'
);


-- 2. Persistir en Parquet en la zona de cuarentena todos los registros defectuosos
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados/'
USING parquet
SELECT
    *,
    CASE
        -- Se crea para cada caso las categorías de rechazo --
        WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
        WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
        WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
    END AS motivo_rechazo
FROM telemetria_raw
WHERE temperatura_c IS NULL OR retraso_min < 0;


-- 3. Consulta resumen (KPI de calidad e integridad de datos)
WITH evaluacion_calidad AS (
    SELECT
        CASE
            WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 1
            ELSE 0
        END AS en_cuarentena
    FROM telemetria_raw
)
-- De los datos erróneos categorizados se muestra el resumen de calidad --
SELECT
    COUNT(*) AS total_leidos,
    SUM(CASE WHEN en_cuarentena = 0 THEN 1 ELSE 0 END) AS registros_validos,
    SUM(en_cuarentena) AS registros_cuarentena,
    ROUND(
        (SUM(CASE WHEN en_cuarentena = 0 THEN 1 ELSE 0 END) * 100.0) / COUNT(*), 2) 
        AS porcentaje_integridad
FROM evaluacion_calidad;