# -*- coding: utf-8 -*-

import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)

# Configuracion
BROKER = "kafka:9092"
TOPICO = "citybikes_bicing"

RUTA_EVENTOS = "file:///tmp/citybikes_eventos"
RUTA_CHECKPOINT = "file:///tmp/citybikes_checkpoint"
RUTA_RESULTADOS = "file:///tmp/citybikes_indicadores"

# Esquema explicito de los mensajes JSON
schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("capturado_en", LongType(), True)
])


def ejecutar_streaming(spark):

    print("=" * 65)
    print("CITYBIKES - SPARK STRUCTURED STREAMING")
    print("Broker:", BROKER)
    print("Topico:", TOPICO)
    print("Checkpoint:", RUTA_CHECKPOINT)
    print("=" * 65)

    # Consumir mensajes desde Kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", BROKER) \
        .option("subscribe", TOPICO) \
        .option("startingOffsets", "earliest") \
        .load()

    # Interpretar el contenido JSON
    mensajes = kafka_df.select(
        F.col("key").cast("string").alias("clave"),
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("datos"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset")
    )

    estaciones = mensajes.select(
        "datos.*",
        "clave",
        "kafka_partition",
        "kafka_offset"
    )

    # Validar los registros recibidos
    validos = estaciones.filter(
        F.col("station_id").isNotNull() &
        (F.col("station_id") == F.col("clave")) &
        F.col("last_reported").isNotNull() &
        F.col("capturado_en").isNotNull() &
        (F.col("num_bikes_available") >= 0) &
        (F.col("num_docks_available") >= 0)
    ).drop("clave")

    validos.printSchema()

    # Guardar las observaciones mediante streaming
    consulta = validos.writeStream \
        .format("json") \
        .outputMode("append") \
        .option("path", RUTA_EVENTOS) \
        .option("checkpointLocation", RUTA_CHECKPOINT) \
        .trigger(processingTime="10 seconds") \
        .start()

    print("Streaming iniciado correctamente.")
    print("Esperando mensajes desde Kafka...")

    ultimo_lote = -1
    total_recibidos = 0

    try:

        while consulta.isActive:

            progreso = consulta.lastProgress

            if progreso:

                lote = progreso["batchId"]

                if lote != ultimo_lote:

                    ultimo_lote = lote
                    registros = progreso["numInputRows"]

                    total_recibidos += registros

                    if registros > 0:

                        print("\n" + "=" * 65)
                        print("MICROLOTE PROCESADO")
                        print("Batch ID:", lote)
                        print("Fecha:", progreso["timestamp"])
                        print("Registros recibidos:", registros)
                        print(
                            "Total recibido en esta ejecucion:",
                            total_recibidos
                        )
                        print("Observaciones guardadas en JSON")
                        print("Checkpoint actualizado")
                        print("=" * 65)

            time.sleep(2)

        consulta.awaitTermination()

    except KeyboardInterrupt:

        print("\nStreaming detenido por el usuario.")

    finally:

        if consulta.isActive:
            consulta.stop()


def calcular_indicadores(spark):

    print("=" * 65)
    print("CITYBIKES - CALCULO DE INDICADORES")
    print("=" * 65)

    # Leer las observaciones capturadas por streaming
    datos = spark.read.json(RUTA_EVENTOS)

    total_registros = datos.count()

    print("Total de observaciones capturadas:", total_registros)

    # Ordenar las observaciones de cada estacion
    ventana = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(),
        F.col("capturado_en").desc(),
        F.col("kafka_offset").desc()
    )

    # Conservar solamente la observacion mas reciente
    recientes = datos.withColumn(
        "numero_fila",
        F.row_number().over(ventana)
    ).filter(
        F.col("numero_fila") == 1
    ).drop("numero_fila").cache()

    total_estaciones = recientes.count()

    print("Estaciones unicas:", total_estaciones)
    print(
        "Observaciones anteriores descartadas:",
        total_registros - total_estaciones
    )

    if total_estaciones == 0:
        raise ValueError("No existen estaciones para analizar")

    # Calcular totales mediante Spark
    indicadores = recientes.agg(
        F.count("station_id").alias(
            "cantidad_estaciones"
        ),
        F.sum("num_bikes_available").alias(
            "total_bicicletas_disponibles"
        ),
        F.sum("num_docks_available").alias(
            "total_espacios_libres"
        )
    )

    # Capacidad observada de las estaciones
    indicadores = indicadores.withColumn(
        "capacidad_observada",
        F.col("total_bicicletas_disponibles") +
        F.col("total_espacios_libres")
    )

    # Calcular el porcentaje de ocupacion
    indicadores = indicadores.withColumn(
        "porcentaje_ocupacion",
        F.when(
            F.col("capacidad_observada") > 0,
            F.round(
                F.col("total_bicicletas_disponibles") *
                100.0 / F.col("capacidad_observada"),
                2
            )
        )
    )

    # Incorporar fecha y hora del calculo en UTC
    indicadores = indicadores.withColumn(
        "fecha_calculo",
        F.date_format(
            F.current_timestamp(),
            "yyyy-MM-dd HH:mm:ss"
        )
    )

    indicadores = indicadores.select(
        "fecha_calculo",
        "cantidad_estaciones",
        "total_bicicletas_disponibles",
        "total_espacios_libres",
        "capacidad_observada",
        "porcentaje_ocupacion"
    ).cache()

    # Mostrar resultados
    print("\nINDICADORES FINALES")

    indicadores.show(truncate=False, vertical=True)

    # Exportar resultados calculados mediante Spark
    indicadores.coalesce(1).write \
        .mode("overwrite") \
        .json(RUTA_RESULTADOS)

    print("Archivo JSON generado correctamente.")
    print("Ruta:", RUTA_RESULTADOS)

    indicadores.unpersist()
    recientes.unpersist()


def main():

    if len(sys.argv) != 2 or sys.argv[1] not in (
        "streaming", "batch"
    ):
        print("Uso: procesamiento_spark.py streaming")
        print("Uso: procesamiento_spark.py batch")
        sys.exit(1)

    spark = SparkSession.builder \
        .appName("Citybikes_Bicing_Evaluacion") \
        .config("spark.sql.shuffle.partitions", "3") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try:

        if sys.argv[1] == "streaming":
            ejecutar_streaming(spark)

        elif sys.argv[1] == "batch":
            calcular_indicadores(spark)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
