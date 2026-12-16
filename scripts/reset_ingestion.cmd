@echo off
REM ATTENTION : vide le topic Kafka network-flows, les donnees HDFS /data/raw/stream et le checkpoint.
REM Arrete d'abord le job Spark (Ctrl+C dans son terminal). A utiliser avant de recharger l'historique.
set /p "OK=Supprimer le topic network-flows, /data/raw/stream et le checkpoint ? (oui/non) : "
if /i not "%OK%"=="oui" (
    echo Annule.
    exit /b 0
)

docker exec nid_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic network-flows
REM Laisse a Kafka le temps de finir la suppression avant de recreer le topic
timeout /t 8 /nobreak >nul
docker exec nid_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic network-flows --partitions 3 --replication-factor 1
docker exec nid_namenode hdfs dfs -rm -r -f /data/raw/stream /data/checkpoints/stream_hdfs

echo Termine. Verifie avec : docker exec nid_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
