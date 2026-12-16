@echo off
REM Lance le job Kafka -> HDFS dans le conteneur spark-client (le depot est monte dans /opt/app).
REM Les reglages Spark (memoire, replication 2, packages) sont dans infra/spark-defaults.conf.
REM Options : --max-offsets 30000 (evenements max par lot)  --trigger 10 (secondes entre deux lots)
docker exec -it nid_spark_client /opt/spark/bin/spark-submit /opt/app/ingestion/stream_to_hdfs.py %*
