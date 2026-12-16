"""Run with Spark 3.5.7: spark-submit tests/task_d_contract.py."""
import importlib.util
import json
import os
from pathlib import Path
from urllib.parse import unquote
from unittest.mock import MagicMock, patch

from pyspark.ml.classification import LogisticRegressionModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import date_format


root = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "task_d",
    root / "streaming/stream_kafka_to_postgres.py",
)
task_d = importlib.util.module_from_spec(spec)
spec.loader.exec_module(task_d)

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("TaskDContract")
    .getOrCreate()
)
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
spark.sparkContext.setLogLevel("ERROR")


def event(identifier, port=80, duration=123,
          timestamp="2026-11-15 12:00:00"):
    return json.dumps({
        "event_id": identifier,
        "event_ts": timestamp,
        "label": "BENIGN",
        "features": {
            "Destination Port": port,
            "Flow Duration": duration,
        },
    })


try:
    values = [
        event("number"),
        event("string", "443", "321"),
        event("null", None),
        event("nan", "NaN"),
        event("inf", "Infinity"),
        event("bad", "oops"),
        event("bad-time", timestamp="invalid"),
        event("trailing-time", timestamp="2026-11-15 12:00:00 extra"),
        event(""),
        "{invalid",
        event("missing-duration", duration=None),
    ]

    messages = spark.createDataFrame(
        [(value,) for value in values],
        ["message"],
    )

    model = LogisticRegressionModel.load(
        unquote((root / "intrusion_lr_model").as_uri())
    )

    parsed = task_d.parse_events(messages)
    predictions = task_d.temporary_predictions(parsed, model)
    result = task_d.postgres_projection(predictions).collect()

    assert {row.event_id for row in result} == {
        "number",
        "string",
    }
    assert all(
        row.actual_label == "BENIGN"
        and row.prediction in (0.0, 1.0)
        for row in result
    )
    assert parsed.filter(parsed.event_id == "number").select(
        date_format("event_ts", "yyyy-MM-dd HH:mm:ss")
    ).first()[0] == "2026-11-15 12:00:00"

    assert task_d.KAFKA_TOPIC == os.getenv("KAFKA_TOPIC", "network-flows")

    with patch.dict(os.environ, {"MODEL_ADAPTER": "unexpected:transform", "MODEL_MODE": "task-c"}):
        try:
            task_d.predict(parsed)
        except RuntimeError as exc:
            assert "MODEL_ADAPTER" in str(exc)
        else:
            raise AssertionError("Adapter bypass was accepted")

    with patch.dict(os.environ, {"MODEL_ADAPTER": "", "MODEL_MODE": "task-c", "MODEL_PATH": ""}):
        with patch.object(task_d.PipelineModel, "load", side_effect=OSError("missing")):
            try:
                task_d.predict(parsed)
            except RuntimeError as exc:
                assert task_d.TASK_C_MODEL_PATH in str(exc)
                assert "No temporary fallback" in str(exc)
            else:
                raise AssertionError("Missing model was accepted")

    task_c_message = json.loads(event("task-c", duration="Infinity"))
    task_c_message["features"].update({
        "Fwd Header Length": 24,
        "Fwd Header Length.1": 36,
        "Fwd Header Length34": 48,
    })
    task_c_events = task_d.parse_events(spark.createDataFrame(
        [(json.dumps(task_c_message),)], ["message"]
    ))
    with patch.dict(os.environ, {"MODEL_ADAPTER": "", "MODEL_MODE": "task-c", "MODEL_PATH": ""}):
        with patch.object(task_d.PipelineModel, "load") as load:
            stage = MagicMock(spec=task_d.ImputerModel)
            stage.getInputCols.return_value = task_d.task_c_feature_names()
            load.return_value.stages = [stage]
            task_d.predict(task_c_events)
            load.assert_called_once_with(
                task_d.TASK_C_MODEL_PATH
            )
            prepared = load.return_value.transform.call_args.args[0]
    assert prepared.columns[3:] == task_d.TASK_C_FEATURES.read_text(
        encoding="utf-8-sig"
    ).splitlines()
    row = prepared.first()
    assert row["Destination Port"] == 80.0
    assert row["Flow Duration"] is None
    assert row["Total Fwd Packets"] is None
    assert row["Fwd Header Length34"] == 48.0
    assert row["Fwd Header Length55"] == 36.0

    print(
        "PASS: input validation, temporary model, "
        "output contract and Task C input preparation"
    )

finally:
    spark.stop()
