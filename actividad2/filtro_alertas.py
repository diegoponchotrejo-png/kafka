import json
import os
from contextlib import closing

from kafka import KafkaConsumer, KafkaProducer


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all")
    try:
        consumer = KafkaConsumer(
            "telemetria-bruta",
            bootstrap_servers=bootstrap,
            group_id="filtro-alertas",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            max_poll_records=1,
        )
        with closing(consumer):
            print("Esperando telemetría bruta...", flush=True)
            for mensaje in consumer:
                evento = json.loads(mensaje.value)
                if evento["temperatura"] > 30:
                    producer.send(
                        "alertas-criticas", key=mensaje.key, value=mensaje.value
                    ).get(timeout=15)
                    print(f"Alerta publicada: {evento}", flush=True)
                consumer.commit()
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()


if __name__ == "__main__":
    main()
