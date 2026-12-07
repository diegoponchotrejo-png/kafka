import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


def main():
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
    )
    try:
        while True:
            evento = {
                "sensor_id": random.choice(("S-01", "S-02", "S-03", "S-04")),
                "temperatura": round(random.uniform(15, 38), 2),
                "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            }
            producer.send(
                "telemetria-bruta", key=evento["sensor_id"].encode(), value=evento
            ).get(timeout=15)
            print(evento, flush=True)
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()


if __name__ == "__main__":
    main()
