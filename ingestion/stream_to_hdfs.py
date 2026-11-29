# ingestion/stream_to_hdfs.py
"""Job Spark Structured Streaming : Kafka -> HDFS (Parquet).

Lancement depuis la racine du dépôt (conteneur spark-client) :
  docker exec -it nid_spark_client /opt/spark/bin/spark-submit /opt/app/ingestion/stream_to_hdfs.py

Options :
  --max-offsets  nombre max d'événements lus par lot (défaut 30000) : évite de saturer la mémoire
                 des executors (512 Mo) quand beaucoup d'événements sont en attente dans Kafka
  --trigger      secondes entre deux lots (défaut 10)
"""
import argparse
import os
import sys

sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from schema import KAFKA_TOPIC  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.functions import col, from_json  # noqa: E402
from pyspark.sql.types import MapType, StringType, StructField, StructType  # noqa: E402

HDFS_OUTPUT = "hdfs://namenode:9000/data/raw/stream"
HDFS_CHECKPOINT = "hdfs://namenode:9000/data/checkpoints/stream_hdfs"

# Contrat des messages Kafka (voir schema.py). Les features sont lues en texte : B et C les convertissent en nombres.
spark_schema = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("label", StringType(), True),
        StructField("features", MapType(StringType(), StringType()), True),
    ]
)


def main():
    parser = argparse.ArgumentParser(description="Kafka -> HDFS (Parquet)")
    parser.add_argument("--max-offsets", type=int, default=30000, help="Événements max par lot")
    parser.add_argument("--trigger", type=int, default=10, help="Secondes entre deux lots")
    args = parser.parse_args()

    # Connexion au cluster Spark (pas en local)
    spark = SparkSession.builder.appName("KafkaToHDFS").master("spark://spark-master:7077").getOrCreate()

    # Lecture de Kafka (depuis l'intérieur du réseau Docker : kafka:9092)
    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )

    # Parsing du JSON
    parsed_df = df.select(from_json(col("value").cast("string"), spark_schema).alias("data")).select("data.*")

    # Écriture dans HDFS en Parquet, avec checkpoint (reprise sans perte ni doublon)
    query = (
        parsed_df.writeStream.format("parquet")
        .option("path", HDFS_OUTPUT)
        .option("checkpointLocation", HDFS_CHECKPOINT)
        .trigger(processingTime=f"{args.trigger} seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
