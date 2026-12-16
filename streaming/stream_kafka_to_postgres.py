import logging
import os
import uuid
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegressionModel
from pyspark.ml.feature import ImputerModel, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    abs as sql_abs,
    col,
    element_at,
    from_json,
    isnan,
    lit,
    map_contains_key,
    trim,
    try_to_timestamp,
    when,
)
from pyspark.sql.types import (
    MapType,
    StringType,
    StructField,
    StructType,
)


KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "network-flows")

TASK_C_MODEL_PATH = "hdfs://namenode:9000/data/models/ids_v1"
TEMPORARY_MODEL_PATH = "/opt/spark/intrusion_lr_model"
TASK_C_FEATURES = Path(__file__).with_name("features_ids_v1.txt")

POSTGRES_URL = os.getenv(
    "POSTGRES_JDBC_URL",
    "jdbc:postgresql://nid_postgres:5432/intrusion_db",
)
POSTGRES_USER = os.getenv("POSTGRES_USER", "intrusion_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION",
    "hdfs://namenode:9000/network-intrusion-detection/"
    "checkpoints/postgres-network-flows-"
    + ("v1" if os.getenv("MODEL_MODE", "").lower() == "temporary" else "ids-v1"),
)


def parse_events(messages):
    """Read Task A's Kafka envelope."""
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("label", StringType()),
        StructField("features", MapType(StringType(), StringType())),
    ])

    return (
        messages
        .select(from_json(col("message"), schema).alias("data"))
        .select("data.*")
        .withColumn(
            "event_ts",
            try_to_timestamp("event_ts", lit("yyyy-MM-dd HH:mm:ss")),
        )
        .filter(
            col("event_id").isNotNull()
            & (trim(col("event_id")) != "")
            & col("event_ts").isNotNull()
            & col("features").isNotNull()
        )
    )


def temporary_predictions(events, model):
    """Temporary demonstration model: fixed two-feature order."""
    prepared = events

    for source, target in [
        ("Destination Port", "destination_port"),
        ("Flow Duration", "flow_duration"),
    ]:
        prepared = prepared.withColumn(
            target,
            element_at("features", source).cast("double"),
        )
        prepared = prepared.filter(
            col(target).isNotNull()
            & ~isnan(target)
            & (sql_abs(col(target)) != float("inf"))
        )

    assembler = VectorAssembler(
        inputCols=["destination_port", "flow_duration"],
        outputCol="features_vector",
    )

    return model.transform(assembler.transform(prepared))


def predict(events):
    mode = (os.getenv("MODEL_MODE") or "task-c").lower()
    if mode not in ("task-c", "temporary"):
        raise ValueError(f"Unknown MODEL_MODE: {mode}")
    if os.getenv("MODEL_ADAPTER"):
        raise RuntimeError("MODEL_ADAPTER is disabled: select task-c or temporary explicitly.")
    default_path = TEMPORARY_MODEL_PATH if mode == "temporary" else TASK_C_MODEL_PATH
    model_path = os.getenv("MODEL_PATH") or default_path

    if mode == "task-c":
        if model_path != TASK_C_MODEL_PATH:
            raise RuntimeError(
                f"Task C requires {TASK_C_MODEL_PATH}; MODEL_PATH={model_path!r} is not allowed."
            )
        try:
            model = PipelineModel.load(TASK_C_MODEL_PATH)
        except Exception as exc:
            raise RuntimeError(
                f"Cannot load Task C model {TASK_C_MODEL_PATH}. "
                "Ask Task C for the original ids_v1 PipelineModel and check HDFS. "
                "No temporary fallback will be used."
            ) from exc
        expected = task_c_feature_names()
        if not model.stages or not isinstance(model.stages[0], ImputerModel):
            raise RuntimeError("ids_v1 does not start with the expected fitted Imputer.")
        if list(model.stages[0].getInputCols()) != expected:
            raise RuntimeError("ids_v1 input columns differ from the 68-feature contract.")
        print(f"MODEL_MODE=task-c MODEL_PATH={TASK_C_MODEL_PATH} features={len(expected)}", flush=True)
        return model.transform(task_c_inputs(events))

    print(
        "WARNING: temporary two-feature model; "
        "detection quality is unvalidated",
        flush=True,
    )

    model = LogisticRegressionModel.load(model_path)
    return temporary_predictions(events, model)


def task_c_feature_names():
    names = TASK_C_FEATURES.read_text(encoding="utf-8-sig").splitlines()
    if len(names) != 68 or len(set(names)) != 68 or any(not name.strip() for name in names):
        raise RuntimeError("Expected exactly 68 distinct feature names in features_ids_v1.txt.")
    return names


def task_c_inputs(events):
    """Expose the fitted pipeline's numeric inputs from Task A's Kafka map."""
    aliases = {
        "Fwd Header Length34": "Fwd Header Length",
        "Fwd Header Length55": "Fwd Header Length.1",
    }
    inputs = []
    for name in task_c_feature_names():
        raw_value = element_at("features", name)
        if name in aliases:
            # Prefer the exact contract key, even when the value is null.
            raw_value = when(map_contains_key("features", name), raw_value).otherwise(
                element_at("features", aliases[name])
            )
        value = raw_value.cast("double")
        inputs.append(
            when(~isnan(value) & (sql_abs(value) != float("inf")), value).alias(name)
        )
    # The scaler creates a vector named "features". Drop the original map here.
    return events.select("event_id", "event_ts", "label", *inputs)


def postgres_projection(predictions):
    return (
        predictions
        .select(
            "event_id",
            "event_ts",
            col("label").alias("actual_label"),
            col("prediction").cast("double").alias("prediction"),
        )
        .filter(
            col("prediction").isNotNull()
            & ~isnan("prediction")
            & (sql_abs(col("prediction")) != float("inf"))
        )
    )


def save_to_postgres(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    staging_table = "intrusion_predictions_stage_" + uuid.uuid4().hex

    driver_class = "org.postgresql.Driver"
    jvm = batch_df.sparkSession._jvm
    # Use Spark's registry to find the driver loaded via --packages.
    registry = jvm.org.apache.spark.sql.execution.datasources.jdbc.DriverRegistry
    registry.register(driver_class)
    properties = jvm.java.util.Properties()
    properties.setProperty("user", POSTGRES_USER)
    properties.setProperty("password", POSTGRES_PASSWORD)
    connection = registry.get(driver_class).connect(POSTGRES_URL, properties)

    statement = None
    try:
        statement = connection.createStatement()
        (
            batch_df
            .dropDuplicates(["event_id"])
            .write
            .format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", staging_table)
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PASSWORD)
            .option("driver", driver_class)
            .mode("errorifexists")
            .save()
        )

        connection.setAutoCommit(False)
        inserted = statement.executeUpdate(
            "INSERT INTO intrusion_predictions "
            "(event_id, event_ts, actual_label, prediction, processed_at) "
            "SELECT event_id, event_ts, actual_label, prediction, "
            "(CURRENT_TIMESTAMP AT TIME ZONE 'UTC') "
            "FROM " + staging_table + " "
            "ON CONFLICT (event_id) DO NOTHING"
        )
        statement.executeUpdate("DROP TABLE " + staging_table)
        connection.commit()
        print(f"Committed batch={batch_id} inserted={inserted}", flush=True)

    except Exception:
        try:
            connection.setAutoCommit(False)
            connection.rollback()
            if statement is not None:
                statement.executeUpdate("DROP TABLE IF EXISTS " + staging_table)
                connection.commit()
        except Exception:
            logging.exception("Could not remove staging table %s", staging_table)
        raise

    finally:
        try:
            if statement is not None:
                statement.close()
        finally:
            connection.close()


def main():
    if not POSTGRES_PASSWORD:
        raise RuntimeError("POSTGRES_PASSWORD doit etre definie.")

    spark = (
        SparkSession.builder
        .appName("NetworkIntrusionDetection")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Task A timestamps have no timezone.
    # Confirm the source timezone with Task A.
    spark.conf.set(
        "spark.sql.session.timeZone",
        os.getenv("EVENT_TIMEZONE", "UTC"),
    )
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    if (os.getenv("MODEL_MODE") or "task-c").lower() == "task-c":
        # Inferring constraints across all fitted imputation expressions
        # dominated planning time for even a three-event micro-batch.
        spark.conf.set("spark.sql.constraintPropagation.enabled", "false")

    try:
        reader = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVER)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
        )
        if os.getenv("MAX_OFFSETS_PER_TRIGGER"):
            limit = int(os.environ["MAX_OFFSETS_PER_TRIGGER"])
            if limit <= 0:
                raise ValueError("MAX_OFFSETS_PER_TRIGGER must be positive.")
            reader = reader.option("maxOffsetsPerTrigger", limit)
        source = reader.load()

        messages = source.selectExpr(
            "CAST(value AS STRING) AS message"
        )

        predictions = predict(parse_events(messages))

        writer = (
            postgres_projection(predictions)
            .writeStream
            .foreachBatch(save_to_postgres)
            .option("checkpointLocation", CHECKPOINT_LOCATION)
        )

        if os.getenv("AVAILABLE_NOW", "false").lower() == "true":
            writer = writer.trigger(availableNow=True)

        query = writer.start()

        print(
            "Kafka -> Spark -> PostgreSQL started; topic="
            + KAFKA_TOPIC + "; checkpoint=" + CHECKPOINT_LOCATION,
            flush=True,
        )

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()



