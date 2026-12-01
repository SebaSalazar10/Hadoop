# Evaluación Final Big Data — Kafka y Spark

**Estudiante:** Sebastián Salazar  
**Institución:** INACAP

## Descripción

Procesamiento Near Real-Time de datos de bicicletas compartidas de Bicing Barcelona mediante Citybikes, Apache Kafka y Spark Structured Streaming.

## Ejecución

En Ubuntu, activar el entorno virtual y ejecutar:

`source /root/kafka-citybikes-venv/bin/activate`

`python productor_citybikes.py`

En el contenedor spark-master, configurar Python 3 y ejecutar:

`spark-submit --master local[1] --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py streaming`

Para calcular los indicadores después de detener el streaming:

`spark-submit --master local[1] /tmp/procesamiento_spark.py batch`

## Resultados

- Observaciones procesadas: 4376.
- Estaciones únicas: 547.
- Bicicletas disponibles: 4289.
- Espacios libres: 9243.
- Ocupación: 31,7 %.
- Fecha del cálculo: 01/12/2026 19:58:54 UTC.

## Dashboard Looker Studio

https://datastudio.google.com/reporting/46788ae3-a862-4d1f-8ba0-a6d4d9460fd6
