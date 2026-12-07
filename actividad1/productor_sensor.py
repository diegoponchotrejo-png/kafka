import json
import os
import random
import time

from kafka import KafkaProducer


def main():
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
    )
    try:
        while True:
            lectura = {
                "sensor_id": random.choice(("S-01", "S-02", "S-03", "S-04")),
                "temperatura": round(random.uniform(15, 38), 2),
            }
            producer.send(
                "sensores-invernadero", key=lectura["sensor_id"].encode(), value=lectura
            ).get(timeout=15)
            print(lectura, flush=True)
            time.sleep(2)
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()


if __name__ == "__main__":
    main()
