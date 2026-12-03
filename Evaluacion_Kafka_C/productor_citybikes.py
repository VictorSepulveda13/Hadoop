import json
import time
import requests
from datetime import datetime, timezone
from kafka import KafkaProducer

API = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = "172.27.1.16:9092"
TOPIC = "bicing_saturacion_VictorSepulveda13"
INTERVALO = 30

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=3
)

print("=" * 65)
print("EVALUACION FINAL BIG DATA - FORMA C")
print("PRODUCTOR CITYBIKES - BICING BARCELONA")
print("TOPICO:", TOPIC)
print("PARTICIONES:", sorted(producer.partitions_for(TOPIC)))
print("=" * 65)

consulta = 0

try:
    while True:
        consulta += 1

        try:
            respuesta = requests.get(API, timeout=30)
            respuesta.raise_for_status()
            estaciones = respuesta.json()["data"]["stations"]

            pendientes = []

            for estacion in estaciones:
                registro = {
                    "station_id": estacion["station_id"],
                    "num_bikes_available": estacion["num_bikes_available"],
                    "num_docks_available": estacion["num_docks_available"],
                    "last_reported": estacion["last_reported"]
                }

                futuro = producer.send(
                    TOPIC,
                    key=registro["station_id"],
                    value=registro
                )

                pendientes.append((registro, futuro))

            confirmados = 0
            particiones = {}

            for registro, futuro in pendientes:
                metadata = futuro.get(timeout=30)
                confirmados += 1

                particiones[metadata.partition] = (
                    registro["station_id"],
                    metadata.offset
                )

            producer.flush()

            print("\n" + "-" * 65)
            print("Consulta:", consulta)
            print("Fecha UTC:", datetime.now(timezone.utc).isoformat())
            print("Topico:", TOPIC)

            for particion in sorted(particiones):
                estacion, offset = particiones[particion]

                print(
                    "Partition: {} | Offset: {} | Station: {}".format(
                        particion, offset, estacion
                    )
                )

            print("Estaciones API:", len(estaciones))
            print("Mensajes confirmados:", confirmados)
            print("-" * 65, flush=True)

        except Exception as error:
            print("Error de consulta:", error, flush=True)

        time.sleep(INTERVALO)

except KeyboardInterrupt:
    print("\nProductor detenido.")

finally:
    producer.flush()
    producer.close()
