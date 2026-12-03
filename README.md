# Pipeline Unificado de Datos con Spark SQL y Structured Streaming

**Autor:** Leandro Ligero  
**Módulo:** Sistemas de Big Data (IABD) — Laboratorio AEE  
**Tecnologías:** Apache Spark 3.5.3 · HDFS 3.2.1 · Apache Kafka (KRaft) · Docker Compose · Python / SQL  

---

## 1. Descripción y Contexto del Proyecto

Este repositorio contiene la implementación de una plataforma distribuida de ingeniería de datos diseñada para una operadora logística especializada en **distribución farmacéutica a temperatura controlada (cadena de frío)**. La solución unifica el procesamiento histórico por lotes (*Batch*) y la detección temprana de roturas térmicas en tiempo casi real (*Streaming*) sobre un mismo motor distribuido (**Apache Spark 3.5.3**) y un mismo lenguaje declarativo (**Spark SQL**).

La arquitectura se organiza en dos flujos principales:

1. **Capa Batch (100 % Spark SQL):** Ingesta y depuración de registros históricos CSV en HDFS, filtrado de valores nulos o anómalos, cálculo de métricas operativas por ruta y zona logística, y persistencia en formato columnar **Parquet** particionado por zona.
2. **Capa Streaming (Patrón híbrido Kafka + `spark.sql()`):** Consumo continuo de eventos JSON desde un tópico de **Apache Kafka**, deserialización y filtrado de alertas críticas (`temperatura_c > 8.0`) delegados íntegramente a `spark.sql()`, y almacenamiento tolerante a fallos en HDFS mediante *checkpointing*.

---

## 2. Estructura del Repositorio

```text
5075-lab-spark-sql--ligero-leandro-/
├── .gitignore                        # Exclusión de metadatos, metastore_db/, spark-warehouse/, logs y cachés
├── README.md                         # Guía de despliegue, comandos ejecutados y conclusiones técnicas
├── docker-compose.yml                # Orquestación del clúster (HDFS, Kafka KRaft, Spark Master/Worker)
├── sql/
│   └── etl_logistica.sql             # Pipeline Batch 100 % Spark SQL y análisis EXPLAIN EXTENDED (Fase 1)
├── src/
│   └── streaming_alertas_sql.py      # Consumidor Structured Streaming híbrido Kafka + spark.sql() (Fase 2)
└── docs/
    └── informe_evidencias.pdf        # Informe técnico con evidencias E1–E5, métricas Spark UI y citas IEEE
```

---

## 3. Guía de Despliegue y Ejecución Paso a Paso

### Fase 0: Levantamiento de la infraestructura e ingesta en HDFS

1. **Iniciar los servicios del clúster contenedorizado:**
   ```bash
   docker compose up -d
   ```
   *Interfaces web disponibles:* Spark Master UI en `http://localhost:8080` y Spark Application Web UI en `http://localhost:4040` durante sesiones activas.

2. **Crear la estructura de directorios en HDFS y cargar el dataset inicial:**
   ```bash
   docker exec -it namenode hdfs dfs -mkdir -p hdfs://namenode:9000/datos/raw hdfs://namenode:9000/datos/curated hdfs://namenode:9000/datos/alertas_termicas hdfs://namenode:9000/checkpoints/alertas_termicas
   docker cp telemetria_envios.csv namenode:/tmp/
   docker exec -it namenode hdfs dfs -put -f /tmp/telemetria_envios.csv hdfs://namenode:9000/datos/raw/
   ```

---

### Fase 1: Pipeline Batch 100 % Spark SQL

1. **Copiar y ejecutar el script ETL sobre el cliente `spark-sql`:**
   ```bash
   docker cp sql spark-master:/opt/spark/work-dir/
   docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f sql/etl_logistica.sql
   ```

2. **Verificar el particionado físico y los ficheros Parquet en HDFS:**
   ```bash
   docker exec -it namenode hdfs dfs -ls -R hdfs://namenode:9000/datos/curated/resumen_rutas/
   ```
   Se generan cinco directorios de partición (`zona=Centro`, `zona=Este`, `zona=Norte`, `zona=Oeste` y `zona=Sur`) con ficheros `.snappy.parquet` comprimidos y el marcador `_SUCCESS`.

---

### Fase 2: Streaming desde Kafka con Patrón Híbrido `spark.sql()` y Resiliencia

1. **Crear el tópico `telemetria-sensores` en Apache Kafka:**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
   ```

2. **Copiar el script Python y lanzar el job de Structured Streaming:**
   > **Nota técnica:** Se incluye `--conf spark.jars.ivy=/tmp/.ivy2` para redirigir la caché de resolución Maven de Ivy hacia un directorio con permisos de escritura dentro del contenedor `spark-master`.
   ```bash
   docker exec spark-master mkdir -p /opt/spark/work-dir/src
   docker cp src/streaming_alertas_sql.py spark-master:/opt/spark/work-dir/src/
   docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 src/streaming_alertas_sql.py
   ```

3. **Inyectar eventos JSON desde el productor de consola de Kafka:**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic telemetria-sensores --bootstrap-server localhost:9092
   ```
   Ejemplo de mensajes de prueba (solo aquellos con `temperatura_c > 8.0` se persisten en HDFS):
   ```json
   {"id_envio": "ENV-101", "id_ruta": "RUTA-N01", "temperatura_c": 4.5, "marca_tiempo": "2026-12-01T19:00:00"}
   {"id_envio": "ENV-102", "id_ruta": "RUTA-N01", "temperatura_c": 9.2, "marca_tiempo": "2026-12-01T19:01:00"}
   {"id_envio": "ENV-104", "id_ruta": "RUTA-E01", "temperatura_c": 11.4, "marca_tiempo": "2026-12-01T19:03:00"}
   ```

4. **Verificar salida Parquet y metadatos de *checkpointing* tras prueba de caída/reinicio:**
   ```bash
   docker exec -it namenode hdfs dfs -ls hdfs://namenode:9000/datos/alertas_termicas
   docker exec -it namenode hdfs dfs -ls -R hdfs://namenode:9000/checkpoints/alertas_termicas
   docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas`;'
   ```

---

### Fase 3: Auditoría de Ejecución en la Spark Web UI

Con una sesión interactiva de `spark-sql` abierta (`http://localhost:4040`), se auditaron el **DAG Visualization**, el **Event Timeline** y las **Summary Metrics** de la consulta de agregación y ordenación (`GROUP BY id_ruta, zona ORDER BY retraso_medio_min DESC`):

* **Operación de *Shuffle*:** El operador `Exchange` / `AQEShuffleRead` aparece entre etapas debido a la redistribución por clave exigida por `GROUP BY` y `ORDER BY`. Mediante **Adaptive Query Execution (AQE)**, Spark 3.5 reutiliza el intercambio de etapas previas (*Stages 7 y 8 skipped*) y resuelve el *Stage 9* en **0,2 s** leyendo **1.259,0 B (13 registros)**.
* **Rendimiento del *Executor*:** El *Event Timeline* confirma el predominio del cómputo efectivo (`Executor Computing Time` ≈ 130 ms) frente al retardo de planificación y deserialización, con una sobrecarga mínima de recolección de basura (`GC Time` = **11,0 ms**).

---

## 4. Conclusiones Técnicas

* **Unificación declarativa Batch–Streaming:** El uso de vistas temporales (`createOrReplaceTempView`) permite encapsular la lógica de negocio en SQL estándar tanto para ficheros estáticos en HDFS como para flujos continuos desde Kafka, reduciendo la duplicidad de código y facilitando el mantenimiento.
* **Optimización automática mediante Catalyst y Parquet:** El almacenamiento columnar particionado por `zona`, combinado con *Column Pruning* y *Predicate Pushdown* en el plan físico, minimiza la lectura de disco y el tráfico de red durante el *shuffle*.
* **Tolerancia a fallos garantizada:** La persistencia de `offsets/` y `commits/` en `hdfs://namenode:9000/checkpoints/alertas_termicas/` asegura una semántica de recuperación consistente tras interrupciones abruptas del consumidor, procesando los mensajes acumulados en Kafka sin pérdidas ni duplicados.