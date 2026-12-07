# Kafka y sensores de temperatura

En esta práctica simulé cuatro sensores de temperatura para ver cómo se procesan las lecturas conforme van llegando. Usé Kafka en modo KRaft para mover los mensajes, Python para procesarlos, MongoDB para guardarlos y Spark para analizarlos.

## Qué hice en cada script

| Actividad | Script | Qué hice |
| --- | --- | --- |
| 1 | `actividad1/productor_sensor.py` | Mandé el ID del sensor y una temperatura de 15 a 38 °C cada 2 segundos a `sensores-invernadero`. |
| 1 | `actividad1/consumidor_enriquecimiento.py` | Agregué la ubicación, el responsable y la hora de recepción. Guardé cada lectura en `lecturas_enriquecidas`. |
| 2 | `actividad2/productor_sensor.py` | Mandé el ID, la temperatura y la hora del evento cada segundo a `telemetria-bruta`. |
| 2 | `actividad2/filtro_alertas.py` | Leí la telemetría y pasé a `alertas-criticas` solo los eventos con temperatura mayor a 30 °C. |
| 2 | `actividad2/consumidor_mongodb.py` | Guardé los eventos de `alertas-criticas` en `alertas_temperatura`. |
| 3A | `actividad3/conteo_alertas.py` | Conté cuántas alertas llevaba cada sensor. Cuando llegan datos, la tabla se actualiza en intervalos de 5 segundos. |
| 3B | `actividad3/media_por_ventana.py` | Calculé el promedio de temperatura por sensor en ventanas de 30 segundos, con avance de 10 segundos y un watermark de 10 segundos. |

## Cómo dejé preparada la práctica para Windows

Dejé la configuración para Docker Desktop en modo Linux, Python 3.11 y Java 17. Estos son los comandos para preparar el entorno y crear los tres topics desde PowerShell, en la carpeta del proyecto.

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
java -version
docker compose up -d --wait
foreach ($topic in 'sensores-invernadero', 'telemetria-bruta', 'alertas-criticas') {
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1
}
```

Configuré Kafka en `localhost:9092` y MongoDB en `localhost:27017`. Usé la base `kafka_sensores` y dejé las horas en UTC. Las conexiones se pueden cambiar con `KAFKA_BOOTSTRAP` y `MONGO_URI`.

## Cómo se corre la práctica

Para correr la práctica, abro una terminal por script. Cada uno se puede detener con Ctrl+C.

**Actividad 1**

```powershell
.\.venv\Scripts\python.exe .\actividad1\consumidor_enriquecimiento.py
.\.venv\Scripts\python.exe .\actividad1\productor_sensor.py
```

Para revisar lo que guardé, entro a `kafka_sensores → lecturas_enriquecidas` desde MongoDB Compass. En la prueba se guardaron 19 lecturas. En el PDF mostré 10 con su ubicación, su responsable y su hora de recepción.

**Actividad 2**

```powershell
.\.venv\Scripts\python.exe .\actividad2\consumidor_mongodb.py
.\.venv\Scripts\python.exe .\actividad2\filtro_alertas.py
.\.venv\Scripts\python.exe .\actividad2\productor_sensor.py
```

Para comprobar que el filtro funcionó, revisé cuántos documentos había en `alertas_temperatura` y cuántos quedaban fuera del umbral. En la prueba salieron 10 alertas y el conteo de registros fuera del umbral dio cero.

```powershell
docker compose exec -T mongo mongosh kafka_sensores --quiet --eval 'db.alertas_temperatura.countDocuments({})'
docker compose exec -T mongo mongosh kafka_sensores --quiet --eval 'db.alertas_temperatura.countDocuments({temperatura: {$not: {$gt: 30}}})'
```

**Actividad 3**

Para ver las tablas de Spark, dejo corriendo el productor y el filtro de la actividad 2. Abro otras dos terminales y defino `PYSPARK_PYTHON` en las dos.

```powershell
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
```

Corro un comando por terminal, uno para el conteo y otro para el promedio.

```powershell
.\.venv\Scripts\spark-submit.cmd --master 'local[2]' --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 .\actividad3\conteo_alertas.py
.\.venv\Scripts\spark-submit.cmd --master 'local[2]' --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 .\actividad3\media_por_ventana.py
```

La primera vez se descarga el conector de Spark. Dejé un checkpoint por consulta para que cada una pueda retomar su avance al reiniciar. Para el promedio usé la hora del evento. Como las ventanas se traslapan, una alerta puede entrar en tres ventanas. En la tabla solo muestro las ventanas que cambiaron en cada micro-lote.

## Fuentes

- [Guía oficial de Apache Kafka 3.7](https://kafka.apache.org/37/getting-started/quickstart/)
- [Integración de Spark Structured Streaming con Kafka](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html)
