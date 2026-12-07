import os

from pyspark.sql import SparkSession, functions as F


def main():
    spark = (
        SparkSession.builder.appName("Media de alertas por ventana")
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
    alertas = (
        kafka.select(F.from_json(F.col("value").cast("string"), esquema).alias("evento"))
        .select("evento.*")
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        .na.drop()
    )
    medias = (
        alertas.withWatermark("timestamp", "10 seconds")
        .groupBy(F.window("timestamp", "30 seconds", "10 seconds"), "sensor_id")
        .agg(F.round(F.avg("temperatura"), 2).alias("temp_media"))
    )
    consulta = (
        medias.writeStream.format("console")
        .outputMode("update")
        .trigger(processingTime="10 seconds")
        .option("truncate", "false")
        .option("numRows", "30")
        .option("checkpointLocation", "checkpoints/media_por_ventana")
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
