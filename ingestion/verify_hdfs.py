# ingestion/verify_hdfs.py
"""Vérifie l'archivage Kafka -> HDFS : nombre de lignes, doublons et répartition par label.

Lancement (le job stream_to_hdfs.py doit être arrêté, pour ne pas dépasser la mémoire du conteneur) :
  docker exec nid_spark_client /opt/spark/bin/spark-submit /opt/app/ingestion/verify_hdfs.py

Compare "Lignes dans HDFS" au "Total envoyé" affiché par le producteur : les deux doivent être égaux
(plus les événements de test éventuellement restés dans le topic).
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

HDFS_OUTPUT = "hdfs://namenode:9000/data/raw/stream"


def main():
    parser = argparse.ArgumentParser(description="Contrôle de l'archivage HDFS")
    parser.add_argument("--path", default=HDFS_OUTPUT, help="Dossier Parquet à contrôler")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("VerifyHDFS").master("spark://spark-master:7077").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # sortie lisible pour la capture d'écran

    df = spark.read.parquet(args.path)
    total = df.count()
    distinct = df.select("event_id").distinct().count()

    print("\n================ Contrôle de l'archivage HDFS ================")
    print(f"Dossier                : {args.path}")
    print(f"Lignes dans HDFS       : {total}")
    print(f"event_id distincts     : {distinct}")
    print(f"Doublons               : {total - distinct}")
    print("Colonnes               :", ", ".join(df.columns))
    print("\nRépartition par label :")
    df.groupBy("label").count().orderBy(col("count").desc()).show(50, truncate=False)
    print("==============================================================\n")

    spark.stop()


if __name__ == "__main__":
    main()
