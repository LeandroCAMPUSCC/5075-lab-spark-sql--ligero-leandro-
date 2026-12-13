# Misión de Refuerzo: Cuarentena de Datos, Enriquecimiento Stream-Static y Optimización de Joins en Spark SQL

**Entorno:** Clúster Docker Compose (HDFS NameNode/DataNode, Apache Kafka en modo KRaft y Apache Spark Master/Worker).  
**Objetivo:** Resolver las tres incidencias detectadas en preproducción sobre el pipeline logístico farmacéutico —trazabilidad de registros corruptos, enriquecimiento de alertas en tiempo real y verificación de ausencia de *shuffle*— aplicando Spark SQL declarativo y el patrón híbrido (`createOrReplaceTempView` + `spark.sql()`) conforme al currículo del Curso de Especialización en Inteligencia Artificial y Big Data [1].

---

## Estructura de la entrega (Higiene Git)

El trabajo se organiza en la rama `refuerzo-spark-sql` (o subcarpeta `refuerzo/`), manteniendo íntegro el fichero `.gitignore` y excluyendo directorios temporales de ejecución (`metastore_db/`, `spark-warehouse/`):

```text
├── sql/
│   └── auditoria_calidad.sql
├── src/
│   └── streaming_enriquecido_sql.py
├── evidencias/
│   ├── e1_captura_1.png ... e1_captura_3.png
│   ├── e2_captura_1.png ... e2_captura_3.png
│   └── e3_captura_1.png ... e3_captura_4.png
└── REFUERZO.md
```

---

## 1. Bloque 1 — Capa de cuarentena e integridad en Batch (E1)

Para evitar el descarte silencioso de telemetría anómala y habilitar la auditoría forense de sensores y rutas, se creó el directorio HDFS `/datos/cuarentena/batch_rechazados/` y se implementó `sql/auditoria_calidad.sql` sobre `/datos/raw/telemetria_envios.csv`:

* **Aislamiento en cuarentena (Parquet):** se persisten en `/datos/cuarentena/batch_rechazados/` todos los registros con `temperatura_c IS NULL OR retraso_min < 0`, etiquetando `motivo_rechazo` mediante `CASE WHEN` (`MULTIPLE`, `TEMP_NULA` o `RETRASO_NEGATIVO`). La salida en HDFS confirma la escritura correcta de `_SUCCESS` y el fichero `part-00000-...snappy.parquet` (4 126 B).
* **KPI de calidad del dato:** sobre **500** registros leídos se obtuvieron **450** válidos y **50** en cuarentena, lo que arroja un **porcentaje de integridad del 90,00 %**.

### Evidencias E1

![Script sql/auditoria_calidad.sql](evidencias/e1_captura_1.png)

![Ejecución de auditoria_calidad.sql y cálculo del KPI de integridad (90,00 %)](evidencias/e1_captura_2.png)

![Comprobación en HDFS de /datos/cuarentena/batch_rechazados/](evidencias/e1_captura_3.png)

---

## 2. Bloque 2 — Enriquecimiento *Stream-Static* en tiempo real (E2)

Para dotar de contexto histórico a las alertas térmicas sin desplazar lógica fuera de SQL, se crearon los directorios HDFS `/datos/alertas_enriquecidas/` y `/checkpoints/alertas_enriquecidas/` y se desarrolló `src/streaming_enriquecido_sql.py` aplicando el patrón híbrido de Structured Streaming [4]:

* **Registro de vistas temporales:** carga de la tabla estática Parquet `hdfs://namenode:9000/datos/curated/resumen_rutas/` como `catalogo_rutas` y lectura continua desde el *topic* `telemetria-sensores` como `kafka_raw`.
* **Transformación y cruce íntegros en `spark.sql(...)`:** parseo JSON con `from_json`, filtro `temperatura_c > 8.0`, cruce `LEFT JOIN` por `id_ruta`, cálculo de desviación térmica (`ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c`) y clasificación de severidad (`CRITICA` si `>= 12.0`, `ALTA` en caso contrario).
* **Persistencia y validación:** escritura en modo `append` en `/datos/alertas_enriquecidas/` con `checkpointLocation` en HDFS. De los 5 eventos emitidos a Kafka, se descartó `ENV-0002` (2,73 °C) y se persistieron 4 alertas: `ENV-0001` y `ENV-0006` (`Oeste`, `ALTA`), `ENV-9001` (`Centro`, 13,4 °C, desviación +7,99 °C, `CRITICA`) y `ENV-9002` (`RUTA-X99`, inexistente en catálogo, preservada por el `LEFT JOIN` como `ALTA` con `NULL` en `zona`, `temp_media_c` y `desviacion_c`) [4].

### Evidencias E2

![Lanzamiento del trabajo Streaming](evidencias/e2_captura_1.png)

![Verificación de los 5 eventos emitidos en el topic telemetria-sensores](evidencias/e2_captura_2.png)

![Consulta Parquet sobre /datos/alertas_enriquecidas/ con alerta CRITICA y ruta inexistente](evidencias/e2_captura_3.png)

---

## 3. Bloque 3 — Auditoría de optimización en Catalyst y Spark Web UI (E3)

### 3.1. Plan físico de ejecución (`EXPLAIN EXTENDED`)

```text
== Physical Plan ==
* Project (10)
+- * BroadcastHashJoin LeftOuter BuildRight (9)
   :- * Project (4)
   :  +- Project (3)
   :     +- Filter (2)
   :        +- MicroBatchScan (1)
   +- BroadcastExchange (8)
      +- * Filter (7)
         +- * ColumnarToRow (6)
            +- Scan parquet (5)

(1) MicroBatchScan
Output [7]: [key#17, value#18, topic#19, partition#20, offset#21L, timestamp#22, timestampType#23]
class org.apache.spark.sql.kafka010.KafkaSourceProvider$KafkaScan

(2) Filter
Input [7]: [key#17, value#18, topic#19, partition#20, offset#21L, timestamp#22, timestampType#23]
Condition : (isnotnull(value#18) AND (from_json(StructField(temperatura_c,DoubleType,true), cast(value#18 as string), Some(Etc/UTC)).temperatura_c > 8.0))

(3) Project
Output [1]: [from_json(StructField(id_envio,StringType,true), StructField(id_ruta,StringType,true), StructField(temperatura_c,DoubleType,true), StructField(marca_tiempo,TimestampType,true), cast(value#18 as string), Some(Etc/UTC)) AS data#33]
Input [7]: [key#17, value#18, topic#19, partition#20, offset#21L, timestamp#22, timestampType#23]

(4) Project [codegen id : 2]
Output [4]: [data#33.id_envio AS id_envio#35, data#33.id_ruta AS id_ruta#36, data#33.temperatura_c AS temperatura_c#37, data#33.marca_tiempo AS marca_tiempo#38]
Input [1]: [data#33]

(5) Scan parquet
Output [3]: [id_ruta#0, temp_media_c#3, zona#4]
Batched: true
Location: InMemoryFileIndex [hdfs://namenode:9000/datos/curated/resumen_rutas]
PushedFilters: [IsNotNull(id_ruta)]
ReadSchema: struct<id_ruta:string,temp_media_c:double>

(6) ColumnarToRow [codegen id : 1]
Input [3]: [id_ruta#0, temp_media_c#3, zona#4]

(7) Filter [codegen id : 1]
Input [3]: [id_ruta#0, temp_media_c#3, zona#4]
Condition : isnotnull(id_ruta#0)

(8) BroadcastExchange
Input [3]: [id_ruta#0, temp_media_c#3, zona#4]
Arguments: HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=214]

(9) BroadcastHashJoin [codegen id : 2]
Left keys [1]: [id_ruta#36]
Right keys [1]: [id_ruta#0]
Join type: LeftOuter
Join condition: None

(10) Project [codegen id : 2]
Output [8]: [id_envio#35, id_ruta#36, zona#4, temperatura_c#37, temp_media_c#3, round((temperatura_c#37 - temp_media_c#3), 2) AS desviacion_c#31, CASE WHEN (temperatura_c#37 >= 12.0) THEN CRITICA ELSE ALTA END AS nivel_alerta#32, marca_tiempo#38]
Input [7]: [id_envio#35, id_ruta#36, temperatura_c#37, marca_tiempo#38, id_ruta#0, temp_media_c#3, zona#4]
```

### 3.2. ¿Ha aplicado Catalyst un `BroadcastHashJoin` automáticamente? Ventajas frente a `SortMergeJoin` en *streaming*

**Sí.** Catalyst aplicó `BroadcastHashJoin LeftOuter BuildRight` de forma automática porque el tamaño de la tabla estática `catalogo_rutas` (`resumen_rutas`, con 13 filas y ~1025 KiB en memoria) es muy inferior al umbral por defecto de `spark.sql.autoBroadcastJoinThreshold` (10 MB) [2]. Por ello, Spark recolecta el catálogo en el *driver* (151 ms) y lo difunde en memoria a los ejecutores mediante `BroadcastExchange` (6 ms) para resolver el cruce localmente [2], [4].

En un entorno de **Structured Streaming**, esta estrategia es preferible a un `SortMergeJoin` por tres motivos técnicos [2], [4]:

* **Elimina el *shuffle* sobre el flujo continuo:** un `SortMergeJoin` obligaría a reparticionar por red (`Exchange hashpartitioning`) y ordenar (`Sort`) tanto los eventos entrantes de Kafka como la tabla estática en **cada micro-lote**. Con `BroadcastHashJoin`, los eventos del *stream* no se desplazan por la red y se cruzan directamente en memoria dentro del mismo `WholeStageCodegen`.
* **Latencia baja y predecible:** al suprimir la serialización, transferencia de red y ordenación por clave en cada *trigger*, el tiempo de procesamiento por micro-lote se mantiene acotado (1–2 s en nuestra ejecución), previniendo la acumulación de retrasos (*backpressure*).
* **Menor carga de disco y memoria:** suprime la escritura de ficheros intermedios de *shuffle* en disco en cada iteración del *stream*.

### 3.3. Comparativa en la Spark Web UI (`http://localhost:4040`): *Shuffle Read/Write* y *Stages*

La inspección de la Spark Web UI [3] permite contrastar el comportamiento de esta ejecución *Stream-Static* frente a las agregaciones Batch de la práctica anterior:

| Métrica / Aspecto | Práctica Batch anterior (Job 5 / Stage 9) | Práctica Streaming actual (`BroadcastHashJoin`) |
| --- | --- | --- |
| **Volumen de Shuffle Read** | 1259.0 B (1.2 KiB / 13 registros) mediante `AQEShuffleRead` | **0 B** (sin lectura de *shuffle* en ninguno de los *stages*) |
| **Volumen de Shuffle Write** | Generado en los *stages* previos (`Exchange` de Stages 7 y 8) | **0 B** (columnas vacías en todos los *stages*) |
| **Número y estructura de Stages** | 3 *stages* encadenados en el Job 5 (Stages 7 y 8 omitidos por reutilización de *shuffle*, más Stage 9 ejecutado), dentro de un flujo Batch de al menos 9 *stages* acumulados | **5 *stages* totales** en toda la aplicación: Stage 0 (lectura inicial del Parquet estático) + 2 *stages* por micro-lote (Stages 1–2 en `batch = 0` y Stages 3–4 en `batch = 1`) |
| **Operadores de intercambio** | Presencia explícita de `Exchange` y `AQEShuffleRead` (`ShuffledRowRDD`) | Ausencia total de `Exchange` sobre el *stream*; cruce resuelto en memoria con `BroadcastHashJoin` |
| **I/O y duración por etapa** | 0.2 s en Stage 9 (1/1 tarea) tras redistribuir los datos por clave | 5.6 KiB leídos desde Kafka (5/5 tareas en 95 ms–0.6 s) y 959.0 B / 2.4 KiB escritos en Parquet (1/1 tarea) |

**Por qué hay *shuffle* en la práctica anterior y 0 B en esta:** en el Job 5 de la sesión previa se ejecutaba una agregación (`COUNT` y `AVG` agrupados por `id_ruta` y `zona` sobre `telemetria_raw`), lo que obligaba a Catalyst a insertar operadores `Exchange` para redistribuir los registros por clave entre particiones y leer **1259.0 B (1.2 KiB / 13 registros)** mediante `AQEShuffleRead` en el Stage 9 [2], [3]. En cambio, en esta práctica de *streaming* no existen agregaciones ni reparticionado sobre el flujo: al cruzar los eventos de Kafka con una tabla estática reducida (`resumen_rutas`), Catalyst aplica `BroadcastHashJoin` y resuelve el cruce localmente en memoria con **0 B de Shuffle Read/Write** [2], [4].

**Reducción y aislamiento de *Stages*:** mientras que en el flujo Batch anterior cada frontera de *shuffle* (`Exchange`) dividía el DAG en nuevos *stages* secuenciales (Stages 7 → 8 → 9), en el flujo *Stream-Static* cada micro-lote se ejecuta de forma compacta en solo **2 *stages*** (Stages 1–2 y Stages 3–4) tras una única lectura inicial del catálogo (Stage 0) [3]. Evitar esas barreras de *shuffle* suprime la serialización y transferencia de red en cada *trigger*, manteniendo latencias de micro-lote muy reducidas (95 ms en lectura y 0.2 s–1 s en escritura).

### Evidencias E3

![Pestaña Stages de la Spark Web UI con 0 B de Shuffle Read/Write](evidencias/e3_captura_1.png)

![Pestaña SQL / DataFrame con consultas completadas](evidencias/e3_captura_2.png)

![DAG de ejecución mostrando BroadcastExchange y BroadcastHashJoin](evidencias/e3_captura_3.png)

![Plan físico detallado en la Spark Web UI](evidencias/e3_captura_4.png)

---

## Referencias

[1] España, "Real Decreto 279/2021, de 20 de abril, por el que se establece el Curso de especialización en Inteligencia Artificial y Big Data y se fijan los aspectos básicos del currículo," *Boletín Oficial del Estado*, núm. 107, pp. 53463–53495, 5 mayo 2021. [En línea]. Disponible: https://www.boe.es/eli/es/rd/2021/04/20/279

[2] Apache Software Foundation, "Spark SQL, DataFrames and Datasets Guide — Performance Tuning," *Apache Spark Documentation*, 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/sql-performance-tuning.html

[3] Apache Software Foundation, "Web UI — Monitoring and Instrumentation," *Apache Spark Documentation*, 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/web-ui.html

[4] Apache Software Foundation, "Structured Streaming Programming Guide — Stream-static Joins," *Apache Spark Documentation*, 2026. [En línea]. Disponible: https://spark.apache.org/docs/latest/streaming/index.html