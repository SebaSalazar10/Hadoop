# -*- coding: utf-8 -*-

import os
import json
import time
import requests

from datetime import datetime, timezone
from kafka import KafkaProducer

# Configuracion
URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"

BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "172.27.1.16:9092")
TOPICO = "citybikes_bicing"
INTERVALO = 60

# Conexion con Kafka
producer = KafkaProducer(
    bootstrap_servers=BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

consulta = 0

print("PRODUCTOR CITYBIKES - BICING BARCELONA")
print("Broker:", BROKER)
print("Topico:", TOPICO)
print("Intervalo:", INTERVALO, "segundos")

try:
    while True:

        try:
            respuesta = requests.get(URL, timeout=30)
            respuesta.raise_for_status()
            datos = respuesta.json()

            estaciones = datos["data"]["stations"]

        except (requests.RequestException, ValueError, KeyError) as error:
            print("Error consultando la API:", error)
            time.sleep(INTERVALO)
            continue

        consulta += 1
        total = 0
        omitidos = 0
        particiones = {0: 0, 1: 0, 2: 0}
        capturado_en = int(time.time() * 1000)

        print("\n" + "=" * 65)
        print("Consulta numero:", consulta)
        print("Fecha UTC:", datetime.now(timezone.utc).isoformat())
        print("Estaciones recuperadas:", len(estaciones))
        print("=" * 65)

        for estacion in estaciones:

            try:
                if estacion["station_id"] is None:
                    raise ValueError("Identificador invalido")

                mensaje = {
                    "station_id": str(estacion["station_id"]),
                    "num_bikes_available": int(
                        estacion["num_bikes_available"]
                    ),
                    "num_docks_available": int(
                        estacion["num_docks_available"]
                    ),
                    "last_reported": int(estacion["last_reported"]),
                    "capturado_en": capturado_en
                }

                if (
                    mensaje["num_bikes_available"] < 0
                    or mensaje["num_docks_available"] < 0
                ):
                    raise ValueError("Cantidad negativa")

            except (KeyError, TypeError, ValueError):
                omitidos += 1
                continue

            # Publicar cada estacion utilizando su ID como clave
            futuro = producer.send(
                TOPICO,
                key=mensaje["station_id"],
                value=mensaje
            )

            # Esperar confirmacion de Kafka
            metadata = futuro.get(timeout=30)

            particiones[metadata.partition] += 1
            total += 1

            print(
                "Estacion: {} | Bicicletas: {} | Espacios: {} | "
                "Particion: {} | Offset: {}".format(
                    mensaje["station_id"],
                    mensaje["num_bikes_available"],
                    mensaje["num_docks_available"],
                    metadata.partition,
                    metadata.offset
                )
            )

        producer.flush()

        print("\nRESUMEN DE PUBLICACION")
        print("Consulta:", consulta)
        print("Mensajes publicados:", total)
        print("Registros omitidos:", omitidos)

        for particion, cantidad in particiones.items():
            print("Particion {}: {} mensajes".format(
                particion, cantidad
            ))

        print("Proxima consulta en", INTERVALO, "segundos")

        time.sleep(INTERVALO)

except KeyboardInterrupt:
    print("\nProductor detenido por el usuario.")

finally:
    producer.flush()
    producer.close()
    print("Conexion con Kafka cerrada.")

