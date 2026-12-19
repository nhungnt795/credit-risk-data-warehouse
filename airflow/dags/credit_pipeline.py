"""Historical daily replay and a separate, manually triggered training DAG.

The orchestration process uses Airflow's dependencies. Each task launches the
pipeline in its own Python venv, so dbt/sklearn do not share Airflow's constraints.
No database work or raw CSV reads occur while the scheduler parses this module.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

RETRY_SECONDS = int(os.environ["PIPELINE_RETRY_SECONDS"])
RETRIES = int(os.environ["PIPELINE_RETRIES"])
MAX_ACTIVE_RUNS = int(os.environ["PIPELINE_MAX_ACTIVE_RUNS"])
if RETRIES < 0 or RETRY_SECONDS < 0 or MAX_ACTIVE_RUNS < 1:
    raise ValueError("Invalid pipeline retry or concurrency settings")
START = pendulum.parse(os.environ["REPLAY_START_DATE"], tz="UTC")
PYTHON = os.environ["PIPELINE_PYTHON"]


def task(dag, task_id, arguments, env):
    return BashOperator(
        dag=dag,
        task_id=task_id,
        bash_command=f'set -euo pipefail; exec "{PYTHON}" -m credit_warehouse.cli {arguments}',
        env=env,
        append_env=True,
        cwd=os.environ.get("PROJECT_ROOT"),
        retries=RETRIES,
        retry_delay=timedelta(seconds=RETRY_SECONDS),
    )


COMMON = dict(
    start_date=START,
    catchup=False,
    max_active_runs=MAX_ACTIVE_RUNS,
    default_args={"owner": "data-engineering"},
    render_template_as_native_obj=False,
)

with DAG(
    "credit_batch_replay",
    schedule=os.getenv("REPLAY_SCHEDULE") or None,
    params={
        "model_version": Param(os.getenv("MODEL_VERSION", ""), type="string", minLength=1),
        "dataset": Param("train", enum=["train", "test"]),
    },
    description="Daily historical replay; use an existing frozen model; no daily retraining",
    **COMMON,
) as replay:
    env = {
        "BATCH_ID": "replay-{{ params.dataset }}-{{ ds_nodash }}",
        "REPLAY_DATE": "{{ ds }}",
        "DATASET": "{{ params.dataset }}",
        "SCORING_MODEL": "{{ params.model_version }}",
    }
    ingest = task(
        replay,
        "ingest",
        'ingest --batch-id "$BATCH_ID" --dataset "$DATASET" --start "$REPLAY_DATE" --end "$REPLAY_DATE"',
        env,
    )
    load = task(replay, "load", 'load --batch-id "$BATCH_ID"', env)
    build = task(replay, "dbt_build_and_tests", 'build --batch-id "$BATCH_ID"', env)
    export = task(replay, "export_features", 'export --batch-id "$BATCH_ID"', env)
    score = task(
        replay,
        "batch_score",
        'score --export-dir "$OUTPUT_DIR/features/$BATCH_ID/$FEATURE_VERSION" '
        '--model-version "$SCORING_MODEL" --out-of-time-only',
        env,
    )
    report = task(replay, "report", 'report --batch-id "$BATCH_ID" --model-version "$SCORING_MODEL"', env)
    ingest >> load >> build >> export >> score >> report

with DAG(
    "credit_train_baseline",
    schedule=None,
    params={
        "batch_id": Param("", type="string", minLength=1),
        "model_version": Param(os.getenv("MODEL_VERSION", ""), type="string", minLength=1),
    },
    description="Explicit training on an ingested cohort; frozen out-of-time split",
    **COMMON,
) as training:
    env = {"BATCH_ID": "{{ params.batch_id }}", "SCORING_MODEL": "{{ params.model_version }}"}
    build = task(training, "dbt_build_and_tests", 'build --batch-id "$BATCH_ID"', env)
    export = task(training, "export_features", 'export --batch-id "$BATCH_ID"', env)
    train = task(
        training,
        "train",
        'train --export-dir "$OUTPUT_DIR/features/$BATCH_ID/$FEATURE_VERSION" '
        '--model-version "$SCORING_MODEL"',
        env,
    )
    score = task(
        training,
        "batch_score",
        'score --export-dir "$OUTPUT_DIR/features/$BATCH_ID/$FEATURE_VERSION" '
        '--model-version "$SCORING_MODEL"',
        env,
    )
    report = task(training, "report", 'report --batch-id "$BATCH_ID" --model-version "$SCORING_MODEL"', env)
    build >> export >> train >> score >> report
