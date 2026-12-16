"""Append-only integration test for an isolated broker/database.

Requires the agreed intrusion_predictions table, pandas,
kafka-python, psycopg2 and Spark 3.5.7 with Kafka/JDBC dependencies.

Set TASK_D_TEST_WORK, POSTGRES_PASSWORD and TASK_D_SPARK_ARGS.
Use a dedicated broker and database because the replay starts at the
earliest offset and writes predictions for all available events.
"""
import inspect
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from urllib.parse import unquote
import uuid

import psycopg2


root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ingestion"))
import producer as task_a


run_id = uuid.uuid4().hex
work = Path(os.environ["TASK_D_TEST_WORK"]).resolve() / run_id
work.mkdir(parents=True)
print(f"Test workspace: {work}", flush=True)
checkpoint = work / ("checkpoint-" + run_id)

pg_host = os.getenv("PGHOST", "localhost")
pg_port = os.getenv("PGPORT", "5433")
pg_database = os.getenv("PGDATABASE", "intrusion_db")
kafka_server = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

connection = psycopg2.connect(
    host=pg_host,
    port=pg_port,
    dbname=pg_database,
    user=os.getenv("POSTGRES_USER", "intrusion_user"),
    password=os.environ["POSTGRES_PASSWORD"],
    connect_timeout=10,
)

connection.autocommit = True
try:
    real_producer = task_a.create_producer(kafka_server)
except Exception:
    connection.close()
    raise
captured = []


class Capture:
    def send(self, topic, message):
        captured.append(message)
        return real_producer.send(topic, message).get(timeout=30)

    def flush(self):
        real_producer.flush()


def send_csv(csv_path):
    """Run either the original D-branch A producer or the current main producer."""
    if "topic" in inspect.signature(task_a.process_and_send).parameters:
        task_a.process_and_send([str(csv_path)], Capture(), task_a.KAFKA_TOPIC, events_per_sec=0)
    else:
        task_a.process_and_send(str(csv_path), Capture(), events_per_sec=0)


def rows_for(event_ids):
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT event_id, actual_label, prediction, processed_at "
            "FROM intrusion_predictions "
            "WHERE event_id = ANY(%s)",
            (event_ids,),
        )
        return cursor.fetchall()


def run_stream(phase, checkpoint_path):
    environment = dict(
        os.environ,
        AVAILABLE_NOW="true",
        CHECKPOINT_LOCATION=unquote(checkpoint_path.as_uri()),
        KAFKA_BOOTSTRAP_SERVERS=kafka_server,
        KAFKA_TOPIC=task_a.KAFKA_TOPIC,
        POSTGRES_JDBC_URL=os.getenv(
            "POSTGRES_JDBC_URL",
            f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_database}",
        ),
        MODEL_PATH=os.getenv(
            "MODEL_PATH", unquote((root / "intrusion_lr_model").as_uri())
        ),
    )

    environment.pop("MODEL_ADAPTER", None)
    environment["MODEL_MODE"] = "temporary"
    default_submit = "spark-submit.cmd" if os.name == "nt" else "spark-submit"
    command = [
        os.getenv("SPARK_SUBMIT", default_submit),
        "--master",
        "local[2]",
        "--conf",
        "spark.sql.shuffle.partitions=2",
    ]

    command += shlex.split(
        os.getenv("TASK_D_SPARK_ARGS", "")
    )
    command.append(
        str(root / "streaming/stream_kafka_to_postgres.py")
    )

    with (work / (phase + ".log")).open("w") as log:
        subprocess.run(
            command,
            env=environment,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=240,
        )


try:
    csv_path = work / "task-a-input.csv"
    csv_path.write_text(
        " Destination Port, Flow Duration, Label\n"
        "80,100,BENIGN\n"
        "443,500,DDoS\n"
        ",100,BENIGN\n"
        "80,inf,BENIGN\n"
    )

    send_csv(csv_path)

    assert len(captured) == 4
    valid_ids = [
        message["event_id"] for message in captured[:2]
    ]
    invalid_ids = [
        message["event_id"] for message in captured[2:]
    ]

    # Repeat the same UUID at another Kafka offset.
    real_producer.send(task_a.KAFKA_TOPIC, captured[0]).get(timeout=30)

    run_stream("initial", checkpoint)

    assert {
        row[0] for row in rows_for(valid_ids)
    } == set(valid_ids)
    assert not rows_for(invalid_ids)

    original = sorted(rows_for(valid_ids))
    assert len(original) == 2
    assert {row[0]: row[1] for row in original} == dict(
        zip(valid_ids, ["BENIGN", "DDoS"])
    )
    assert all(row[2] in (0.0, 1.0) and row[3] is not None for row in original)
    metadata = (checkpoint / "metadata").read_text()

    csv_path.write_text(
        "Destination Port,Flow Duration,Label\n"
        "53,42,BENIGN\n"
    )
    send_csv(csv_path)

    new_id = captured[-1]["event_id"]
    real_producer.send(task_a.KAFKA_TOPIC, captured[0]).get(timeout=30)

    run_stream("restart", checkpoint)

    assert (
        checkpoint / "metadata"
    ).read_text() == metadata
    assert len(rows_for(valid_ids + [new_id])) == 3
    assert sorted(rows_for(valid_ids)) == original

    # A separate checkpoint forces replay without deleting
    # or changing the first checkpoint.
    run_stream(
        "replay",
        work / ("replay-" + run_id),
    )

    assert len(rows_for(valid_ids + [new_id])) == 3
    assert sorted(rows_for(valid_ids)) == original
    assert not rows_for(invalid_ids)

    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT count(*) "
            "FROM information_schema.tables "
            "WHERE table_schema = current_schema() "
            "AND starts_with(table_name, 'intrusion_predictions_stage_')"
        )
        stages = cursor.fetchone()[0]
    assert stages == 0, f"{stages} staging tables remain"

    result = {
        "status": "PASS",
        "valid_predictions": 3,
        "invalid_events_rejected": 2,
        "same_checkpoint_restart": True,
        "full_replay_idempotent": True,
        "remaining_staging_tables": stages,
    }

    (work / "result.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )
    print(json.dumps(result))

finally:
    try:
        real_producer.close()
    finally:
        connection.close()
