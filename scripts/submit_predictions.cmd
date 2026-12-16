@echo off
setlocal

set "PROJECT_DIR=%~dp0.."
set "PYTHON_SCRIPT=%PROJECT_DIR%\streaming\stream_kafka_to_postgres.py"
set "FEATURES_FILE=%PROJECT_DIR%\streaming\features_ids_v1.txt"
set "MODEL_DIR=%PROJECT_DIR%\intrusion_lr_model"
set "CONTAINER_SCRIPT=/opt/spark/work-dir/stream_kafka_to_postgres.py"
set "CONTAINER_MODEL=/opt/spark/intrusion_lr_model"
if not defined SPARK_DRIVER_CONTAINER (
    docker inspect -f "{{.State.Running}}" nid_spark_client 2>nul | findstr /x "true" >nul
    if errorlevel 1 (
        set "SPARK_DRIVER_CONTAINER=nid_spark_master"
    ) else (
        set "SPARK_DRIVER_CONTAINER=nid_spark_client"
    )
)
if /i "%SPARK_DRIVER_CONTAINER%"=="nid_spark_client" (
    if not defined SPARK_DRIVER_HOST set "SPARK_DRIVER_HOST=spark-client"
    if not defined SPARK_IVY_DIR set "SPARK_IVY_DIR=/tmp/ivy"
) else (
    if not defined SPARK_DRIVER_HOST set "SPARK_DRIVER_HOST=spark-master"
    if not defined SPARK_IVY_DIR set "SPARK_IVY_DIR=/tmp/spark-ivy-cache"
)
if defined MODEL_ADAPTER (
    echo ERREUR : MODEL_ADAPTER non autorise. Utiliser MODEL_MODE=task-c ou temporary.
    exit /b 1
)

set "KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7"

if not exist "%PYTHON_SCRIPT%" (
    echo ERREUR : script Python introuvable.
    exit /b 1
)

if /i not "%MODEL_MODE%"=="temporary" goto model_checked
if defined MODEL_PATH goto model_checked

if not exist "%MODEL_DIR%" (
    echo ERREUR : modele ML introuvable.
    exit /b 1
)

:model_checked
echo Copie du script Python dans Docker...
docker cp "%PYTHON_SCRIPT%" %SPARK_DRIVER_CONTAINER%:%CONTAINER_SCRIPT%
if errorlevel 1 exit /b 1

docker cp "%FEATURES_FILE%" %SPARK_DRIVER_CONTAINER%:/opt/spark/work-dir/features_ids_v1.txt
if errorlevel 1 exit /b 1

if /i not "%MODEL_MODE%"=="temporary" goto model_ready
if defined MODEL_PATH goto model_ready

echo Copie du modele temporaire dans Docker...
for %%C in (%SPARK_DRIVER_CONTAINER% nid_spark_worker1 nid_spark_worker2) do (
    docker exec %%C mkdir -p %CONTAINER_MODEL%
    if errorlevel 1 exit /b 1
    docker cp "%MODEL_DIR%\." %%C:%CONTAINER_MODEL%
    if errorlevel 1 exit /b 1
)

:model_ready
echo Verification du mot de passe PostgreSQL...
if not defined POSTGRES_PASSWORD (
    echo ERREUR : definir POSTGRES_PASSWORD avant le lancement.
    exit /b 1
)

echo Lancement du pipeline Spark...
docker exec -e POSTGRES_PASSWORD -e KAFKA_TOPIC -e KAFKA_BOOTSTRAP_SERVERS ^
    -e MODEL_PATH -e MODEL_MODE -e MODEL_ADAPTER -e CHECKPOINT_LOCATION ^
    -e MAX_OFFSETS_PER_TRIGGER -e EVENT_TIMEZONE -e POSTGRES_JDBC_URL -e POSTGRES_USER -e AVAILABLE_NOW %SPARK_DRIVER_CONTAINER% ^
    /opt/spark/bin/spark-submit ^
    --master spark://spark-master:7077 ^
    --deploy-mode client ^
    --driver-memory 512m ^
    --executor-memory 512m ^
    --executor-cores 1 ^
    --conf spark.cores.max=2 ^
    --conf spark.driver.host=%SPARK_DRIVER_HOST% ^
    --conf spark.driver.bindAddress=0.0.0.0 ^
    --conf spark.jars.ivy=%SPARK_IVY_DIR% ^
    --packages %KAFKA_PACKAGE%,org.postgresql:postgresql:42.7.4 ^
    %CONTAINER_SCRIPT%

set "EXIT_CODE=%ERRORLEVEL%"
endlocal & exit /b %EXIT_CODE%
