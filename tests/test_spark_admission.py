"""Real Spark/Delta admission tests. Needs Java 17+ and: pip install -e '.[dev,spark]'.

Open-source Spark has no Auto Loader or rescued-data support, so inventory rows are written
directly and rescued type mismatches still need a Databricks acceptance test.
"""

import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")
if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
    pytest.skip("Java is required", allow_module_level=True)

from ingestion import runtime  # noqa: E402

DDL = "id LONG, sequence LONG, event_id STRING, operation STRING, payload STRING"
FIRST, SECOND = "20261228_090000p1100", "20261229_090000p1100"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


class Files:
    """Local stand-in for dbutils.fs."""

    def ls(self, path):
        names = [os.path.join(path, n) for n in os.listdir(path)] if os.path.isdir(path) else [path]
        return [
            SimpleNamespace(path=n, size=os.path.getsize(n), isDir=lambda n=n: os.path.isdir(n))
            for n in names
        ]

    def mkdirs(self, path):
        os.makedirs(path, exist_ok=True)

    def cp(self, origin, destination):
        shutil.copy(origin, destination)
        return True

    def rm(self, path):
        os.remove(path)


@pytest.fixture
def project(spark, config, tmp_path, monkeypatch):
    spark.sql("CREATE SCHEMA IF NOT EXISTS control")
    for table in ["batches", "inventory_s1"]:
        spark.sql(f"DROP TABLE IF EXISTS control.{table}")
    spark.sql(
        "CREATE TABLE control.batches (group_id STRING, batch_id STRING, batch_version BIGINT, "
        "fingerprint STRING, status STRING, owner_run_id STRING, details STRING, "
        "first_seen TIMESTAMP, updated_at TIMESTAMP) USING DELTA"
    )
    spark.sql(
        "CREATE TABLE control.inventory_s1 (file_path STRING, size_bytes LONG, "
        "modified_at TIMESTAMP, manifest STRING, batch_id STRING, raw_batch_id STRING, "
        "discovered_at TIMESTAMP) USING DELTA"
    )
    monkeypatch.setattr(runtime, "table_name", lambda c: "control.batches")
    monkeypatch.setattr(runtime, "inventory_table", lambda c, sid: f"control.inventory_{sid}")
    monkeypatch.setattr(runtime, "update_inventory", lambda *a: True)
    monkeypatch.setattr(runtime, "staging_root", lambda c, gid: str(tmp_path / "admitted"))
    landing = tmp_path / "landing"
    landing.mkdir()
    config["source_paths"]["s1"] = str(landing)
    group = config["processing_groups"][0]

    def deliver(day, folder="", ddl=DDL, row=(1, 1, "e", "I", "p")):
        raw = f"202612{day}_090000+1100"
        target = landing / folder / f"source_{raw}.parquet"
        target.parent.mkdir(exist_ok=True)
        output = tmp_path / "spark_output"
        spark.createDataFrame([row], ddl).coalesce(1).write.mode("overwrite").parquet(str(output))
        shutil.copy(next(output.glob("part-*.parquet")), target)
        now = datetime.now(timezone.utc)
        spark.createDataFrame(
            [
                (
                    str(target),
                    target.stat().st_size,
                    now - timedelta(hours=1),
                    None,
                    raw.replace("+", "p"),
                    raw,
                    now,
                )
            ],
            spark.table("control.inventory_s1").schema,
        ).write.format("delta").mode("append").saveAsTable("control.inventory_s1")
        return str(target)

    def run(run_id):
        ready = runtime.prepare(spark, SimpleNamespace(fs=Files()), config, group, run_id)
        if ready:
            spark.sql(
                "UPDATE control.batches SET status = 'SUCCEEDED' WHERE status = 'STAGED' "
                f"AND owner_run_id = '{run_id}'"
            )
        return ready

    def ledger():
        return {r.batch_id: r for r in spark.table("control.batches").collect()}

    return SimpleNamespace(deliver=deliver, run=run, ledger=ledger, staged=tmp_path / "admitted")


@pytest.mark.parametrize(
    "ddl,column",
    [(f"{DDL}, surprise STRING", "surprise"), (DDL.replace("payload", "Payload"), "Payload")],
)
def test_schema_drift_is_rejected_before_staging_and_later_batch_loads(project, ddl, column):
    row = (1, 1, "e", "I", "p") + (("x",) if "surprise" in ddl else ())
    project.deliver(28, ddl=ddl, row=row)
    project.deliver(29)
    assert project.run("r1")
    ledger = project.ledger()
    assert ledger[FIRST].status == "REJECTED" and column in ledger[FIRST].details
    assert ledger[SECOND].status == "SUCCEEDED"
    assert not list(project.staged.rglob(f"*batch={FIRST}*"))


def test_late_file_for_completed_batch_is_reported_once_and_not_loaded(project):
    original = project.deliver(28)
    assert project.run("r1")
    assert not project.run("r2")
    assert set(project.ledger()) == {FIRST}  # The admitted file itself is never reported.

    late = project.deliver(28, folder="again")
    for run_id in ["r3", "r4"]:
        assert not project.run(run_id)
        ledger = project.ledger()
        assert ledger[FIRST].status == "SUCCEEDED"
        (alert,) = [r for bid, r in ledger.items() if bid.startswith("late_")]
        details = json.loads(alert.details)
        assert alert.status == "REJECTED"
        assert details["file_path"] == late != original
        assert details["completed_batch_id"] == FIRST


def test_acknowledged_late_file_is_not_reported_again(project, spark):
    project.deliver(28)
    project.run("r1")
    project.deliver(28, folder="again")
    project.run("r2")
    spark.sql("UPDATE control.batches SET status = 'SKIPPED' WHERE status = 'REJECTED'")
    project.run("r3")
    assert {r.status for r in project.ledger().values()} == {"SUCCEEDED", "SKIPPED"}


@pytest.mark.parametrize("owner,expected", [("SUCCEEDED", "REJECTED"), ("REJECTED", "SUCCEEDED")])
def test_only_admitted_batches_own_a_version(project, spark, config, owner, expected):
    from ingestion.readiness import version_from_batch

    version = version_from_batch("20261228_090000+1100", "%Y%m%d_%H%M%S%z")
    runtime.merge_state(spark, config, "s1", "other", version, "f", owner, "r0", {})
    project.deliver(28)
    project.deliver(29)
    assert project.run("r1")
    ledger = project.ledger()
    assert ledger[FIRST].status == expected and ledger[SECOND].status == "SUCCEEDED"
