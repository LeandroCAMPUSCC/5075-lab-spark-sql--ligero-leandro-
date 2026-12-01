-- 1. Registrar vista temporal sobre el CSV en HDFS
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
  header "true",
  inferSchema "true"
);

-- 2. Construir tabla resumen_rutas en formato Parquet particionada por zona
DROP TABLE IF EXISTS resumen_rutas;

CREATE TABLE resumen_rutas
USING parquet
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
  id_ruta,
  COUNT(*) AS total_envios,
  ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2) AS temp_media_c,
  zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- 3. Analizar optimizaciones de Catalyst con EXPLAIN EXTENDED
EXPLAIN EXTENDED
SELECT
  id_ruta,
  COUNT(*) AS total_envios,
  ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2) AS temp_media_c,
  zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- 4. Consulta de comprobación sobre la tabla materializada
SELECT * FROM resumen_rutas ORDER BY zona, id_ruta;
