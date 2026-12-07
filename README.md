# Kafka y sensores de temperatura

Práctica de procesamiento en tiempo real con Kafka en modo KRaft, Python, MongoDB y Spark Structured Streaming. Los sensores generan datos simulados.

## Scripts

| Actividad | Script | Qué hace |
| --- | --- | --- |
| 1 | `actividad1/productor_sensor.py` | Publica el ID y una temperatura de 15 a 38 °C cada 2 segundos en `sensores-invernadero`. |
| 1 | `actividad1/consumidor_enriquecimiento.py` | Agrega ubicación, responsable y hora de recepción. Guarda en `lecturas_enriquecidas`. |
| 2 | `actividad2/productor_sensor.py` | Publica ID, temperatura y hora del evento cada segundo en `telemetria-bruta`. |
| 2 | `actividad2/filtro_alertas.py` | Lee la telemetría y publica en `alertas-criticas` si la temperatura supera 30 °C. |
| 2 | `actividad2/consumidor_mongodb.py` | Lee `alertas-criticas` y guarda los eventos en `alertas_temperatura`. |
| 3A | `actividad3/conteo_alertas.py` | Muestra el conteo acumulado por sensor cada 5 segundos cuando llegan datos. |
| 3B | `actividad3/media_por_ventana.py` | Muestra las medias actualizadas por sensor en ventanas de 30 s, con avance de 10 s y watermark de 10 s. |

## Preparación en Windows

Necesitas Docker Desktop en modo Linux, Python 3.11 y Java 17. Ejecuta los comandos desde la carpeta del proyecto en PowerShell. Si ya tienes Kafka y MongoDB locales en los mismos puertos, puedes usar esos servicios y crear los topics en ese Kafka.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
java -version
docker compose up -d --wait
foreach ($topic in 'sensores-invernadero', 'telemetria-bruta', 'alertas-criticas') {
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1
}
```

Kafka se publica en `localhost:9092` y MongoDB en `localhost:27017`. Puedes configurar otras direcciones con `KAFKA_BOOTSTRAP` y `MONGO_URI`. La base es `kafka_sensores`. Los timestamps se guardan y se muestran en UTC.

## Ejecución

Corre cada línea de una actividad en una terminal independiente. Puedes pararlas con Ctrl+C.

**Actividad 1**

```powershell
.\.venv\Scripts\python.exe .\actividad1\consumidor_enriquecimiento.py
.\.venv\Scripts\python.exe .\actividad1\productor_sensor.py
```

En MongoDB Compass abre `mongodb://localhost:27017`, entra en `kafka_sensores → lecturas_enriquecidas` y muestra al menos 10 documentos. Aparecerán después de unos 20 segundos de producción.

**Actividad 2**

```powershell
.\.venv\Scripts\python.exe .\actividad2\consumidor_mongodb.py
.\.venv\Scripts\python.exe .\actividad2\filtro_alertas.py
.\.venv\Scripts\python.exe .\actividad2\productor_sensor.py
```

Para verificar toda la colección `alertas_temperatura`, revisa su total y busca temperaturas que no cumplan el criterio. El segundo conteo esperado es cero.

```powershell
docker compose exec -T mongo mongosh kafka_sensores --quiet --eval 'db.alertas_temperatura.countDocuments({})'
docker compose exec -T mongo mongosh kafka_sensores --quiet --eval 'db.alertas_temperatura.countDocuments({temperatura: {$not: {$gt: 30}}})'
```

**Actividad 3**

Deja corriendo el productor y el filtro de la actividad 2. Abre dos terminales adicionales y define `PYSPARK_PYTHON` en ambas:

```powershell
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
```

Ejecuta un comando por terminal:

```powershell
.\.venv\Scripts\spark-submit.cmd --master 'local[2]' --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 .\actividad3\conteo_alertas.py
.\.venv\Scripts\spark-submit.cmd --master 'local[2]' --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 .\actividad3\media_por_ventana.py
```

La primera ejecución descarga el conector de Spark. Hazla con internet antes de exponer. Si ambos trabajos se ejecutan a la vez en una laptop con poca RAM, preséntalos uno a la vez. Los checkpoints preservan el avance de cada consulta en reinicios. En una primera ejecución, Spark también lee las alertas retenidas. Con `update`, la tabla de medias imprime las ventanas que cambiaron en el micro-lote. Una lectura puede aparecer en tres ventanas superpuestas.

## Fuentes

- [Guía oficial de Apache Kafka 3.7](https://kafka.apache.org/37/getting-started/quickstart/)
- [Integración de Spark Structured Streaming con Kafka](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html)
