import json
import os
from contextlib import closing
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient


def main():
    with MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017")) as mongo:
        mongo.admin.command("ping")
        coleccion = mongo.kafka_sensores.alertas_temperatura
        consumer = KafkaConsumer(
            "alertas-criticas",
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
            group_id="mongo-alertas",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            max_poll_records=1,
            value_deserializer=json.loads,
        )
        with closing(consumer):
            print("Esperando alertas críticas...", flush=True)
            for mensaje in consumer:
                alerta = mensaje.value
                alerta["timestamp"] = datetime.fromisoformat(alerta["timestamp"])
                identificador = f"{mensaje.partition}:{mensaje.offset}"
                coleccion.update_one(
                    {"_id": identificador}, {"$setOnInsert": alerta}, upsert=True
                )
                consumer.commit()
                print(alerta, flush=True)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
