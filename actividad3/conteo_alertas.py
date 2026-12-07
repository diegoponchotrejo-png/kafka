import os

from pyspark.sql import SparkSession, functions as F


def main():
    spark = (
        SparkSession.builder.appName("Conteo de alertas por sensor")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
        .option("subscribe", "alertas-criticas")
        .option("startingOffsets", "earliest")
        .load()
    )
    esquema = "sensor_id STRING, temperatura DOUBLE, timestamp STRING"
    alertas = kafka.select(F.from_json(F.col("value").cast("string"), esquema).alias("evento"))
    conteo = alertas.select("evento.sensor_id").na.drop().groupBy("sensor_id").count()
    consulta = (
        conteo.writeStream.format("console")
        .outputMode("complete")
        .trigger(processingTime="5 seconds")
        .option("checkpointLocation", "checkpoints/conteo_alertas")
        .start()
    )
    try:
        consulta.awaitTermination()
    except KeyboardInterrupt:
        consulta.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
