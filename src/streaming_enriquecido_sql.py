from pyspark.sql import SparkSession


# 1. Inicialización de la sesión Spark (Driver)
spark = (
    SparkSession.builder
    .appName("Streaming_Enriquecido_Kafka_SQL_5075")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# 2. Carga estática de la tabla Parquet histórica (Batch) y registro como vista temporal
df_catalogo = spark.read.parquet(
    "hdfs://namenode:9000/datos/curated/resumen_rutas/"
)
df_catalogo.createOrReplaceTempView("catalogo_rutas")


# 3. Conexión continua al topic de Apache Kafka (Streaming) y registro como vista temporal
df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "latest")
    .load()
)
df_kafka.createOrReplaceTempView("kafka_raw")


# 4. Lógica de negocio 100% declarativa en Spark SQL:
#    - Parseo JSON con from_json y filtro de alerta (temperatura_c > 8.0)
#    - Cruce Stream-Static mediante LEFT JOIN con catalogo_rutas por id_ruta
#    - Cálculo de desviación térmica y clasificación de severidad
df_alertas_enriquecidas = spark.sql("""
    WITH eventos_parseados AS (
        SELECT
            from_json(
                CAST(value AS STRING),
                'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
            ) AS data
        FROM kafka_raw
    ),
    alertas AS (
        SELECT
            data.id_envio,
            data.id_ruta,
            data.temperatura_c,
            data.marca_tiempo
        FROM eventos_parseados
        WHERE data.temperatura_c > 8.0
    )
    SELECT
        a.id_envio,
        a.id_ruta,
        c.zona,
        a.temperatura_c,
        c.temp_media_c,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE
            WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
            ELSE 'ALTA'
        END AS nivel_alerta,
        a.marca_tiempo
    FROM alertas a
    LEFT JOIN catalogo_rutas c
        ON a.id_ruta = c.id_ruta
""")



# 5. Bloque 3 (Auditoría Catalyst): mostrar plan lógico y físico (EXPLAIN EXTENDED)
print("\n" + "=" * 80)
print("EXPLAIN EXTENDED - PLAN DE EJECUCION STREAM-STATIC JOIN")
print("=" * 80)
df_alertas_enriquecidas.explain(True)
print("=" * 80 + "\n")


# 6. Escritura incremental en Parquet (modo append) con checkpointing en HDFS
consulta = (
    df_alertas_enriquecidas.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/")
    .trigger(processingTime="10 seconds")
    .start()
)


consulta.awaitTermination()