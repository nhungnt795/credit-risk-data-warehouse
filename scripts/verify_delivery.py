"""Verify delivered artifacts and publish only aggregate execution evidence."""

from __future__ import annotations

import json
import os
import xml.etree.ElementTree as ET

import psycopg

from credit_warehouse.settings import OUTPUT_DIR, ROOT, connect, sha256, write_json
from credit_warehouse.transform import read_export


def main():
    run = json.loads((OUTPUT_DIR / "latest_run.json").read_text())
    assert run["status"] == "success"
    model_dir = OUTPUT_DIR / "models" / run["model_version"]
    metadata = json.loads((model_dir / "metadata.json").read_text())
    export = OUTPUT_DIR / "features" / run["batch_id"] / metadata["feature_version"]
    frame, manifest = read_export(export)
    assert sha256(export / "features.csv") == metadata["training_features_sha256"]
    assert sha256(model_dir / "model.joblib") == metadata["artifact_sha256"]
    xml = ET.parse(OUTPUT_DIR / "verification/pytest.xml")
    suites = list(xml.getroot().iter("testsuite"))
    tests = sum(int(s.get("tests", "0")) for s in suites)
    assert tests > 0 and all(int(s.get("failures", "0")) + int(s.get("errors", "0")) == 0 for s in suites)
    with connect() as conn:
        scores = conn.execute(
            "select count(*) from gold.application_scores where source_batch_id=%s "
            "and model_version=%s and feature_version=%s",
            (run["batch_id"], run["model_version"], metadata["feature_version"]),
        ).fetchone()[0]
        assert scores == len(frame)
        audit = conn.execute(
            "select status from ops.pipeline_runs where run_id=%s", (run["run_id"],)
        ).fetchone()[0]
        assert audit == "success"
    with psycopg.connect(
        os.environ["AIRFLOW_DATABASE_URL"].replace("postgresql+psycopg2:", "postgresql:")
    ) as conn:
        runs = conn.execute(
            "select distinct on(dag_id) dag_id,run_id,state from dag_run where state='success' "
            "order by dag_id,end_date desc"
        ).fetchall()
        assert runs
        airflow = {}
        for row in runs:
            tasks = conn.execute(
                "select task_id,state from task_instance where dag_id=%s and run_id=%s order by task_id",
                row[:2],
            ).fetchall()
            assert tasks and all(t[1] == "success" for t in tasks)
            airflow[row[0]] = dict(run_id=row[1], state=row[2], tasks={k: v for k, v in tasks})
    result = dict(
        python_tests=tests,
        python_tests_passed=True,
        feature_rows=len(frame),
        predictor_count=len(manifest["features"]),
        score_rows=scores,
        feature_replay_checksum_matches=True,
        model_checksum_matches=True,
        feature_sha256=sha256(export / "features.csv"),
        model_sha256=metadata["artifact_sha256"],
        airflow_runs=airflow,
        pipeline_run=run["run_id"],
        pipeline_state=audit,
    )
    write_json(ROOT / "docs/verification.json", result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
