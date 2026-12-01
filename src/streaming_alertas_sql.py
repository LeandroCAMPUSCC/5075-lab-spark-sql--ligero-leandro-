from pyspark.sql import SparkSession

def main():
    spark = (
        SparkSession.builder
        .appName("StreamingAlertasTermicasSQL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Lectura continua desde Kafka (solo configuración de fuente)
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "telemetria-sensores")
        .option("startingOffsets", "earliest")
        .load()
    )

    # 2. Registro de vista temporal para delegar la lógica a SQL
    df_kafka.createOrReplaceTempView("kafka_raw")

    # 3. Lógica de negocio íntegramente en Spark SQL (parseo JSON + filtrado)
    df_alertas = spark.sql("""
        SELECT
            datos.id_envio,
            datos.id_ruta,
            datos.temperatura_c,
            datos.marca_tiempo
        FROM (
            SELECT from_json(
                CAST(value AS STRING),
                'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
            ) AS datos
            FROM kafka_raw
        )
        WHERE datos.temperatura_c > 8.0
    """)

    # 4. Persistencia continua en HDFS (Parquet + Checkpoint + Trigger 10s)
    query = (
        df_alertas.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
        .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()

if __name__ == "__main__":
    main()
