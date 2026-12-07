import json
import os
from contextlib import closing
from datetime import datetime, timezone

from kafka import KafkaConsumer
from pymongo import MongoClient

SENSORES = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}


def main():
    with MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017")) as mongo:
        mongo.admin.command("ping")
        coleccion = mongo.kafka_sensores.lecturas_enriquecidas
        consumer = KafkaConsumer(
            "sensores-invernadero",
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
            group_id="enriquecimiento-invernadero",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            max_poll_records=1,
            value_deserializer=json.loads,
        )
        with closing(consumer):
            print("Esperando lecturas del invernadero...", flush=True)
            for mensaje in consumer:
                lectura = mensaje.value
                documento = {
                    **lectura,
                    **SENSORES[lectura["sensor_id"]],
                    "timestamp": datetime.now(timezone.utc),
                }
                identificador = f"{mensaje.partition}:{mensaje.offset}"
                coleccion.update_one(
                    {"_id": identificador}, {"$setOnInsert": documento}, upsert=True
                )
                consumer.commit()
                print(documento, flush=True)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
