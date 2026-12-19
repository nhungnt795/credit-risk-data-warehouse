from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
import yaml
from psycopg import sql

from .settings import (
    CONFIG_DIR,
    OUTPUT_DIR,
    ROOT,
    connect,
    features,
    identifier,
    settings,
    sha256,
    write_json,
)

LOG = logging.getLogger(__name__)
METADATA = [
    "dataset",
    "case_id",
    "date_decision",
    "week_num",
    "feature_version",
    "source_batch_id",
    "feature_hash",
    "availability_assumed",
]


def query_frame(conn, query, params=None):
    cursor = conn.execute(query, params)
    return pd.DataFrame(cursor.fetchall(), columns=[d.name for d in cursor.description])


def build(batch_id="", feature_version=None, force=False, docs=False):
    feature_config = settings()["features"]
    feature_version = feature_version or feature_config["version"]
    if batch_id:
        identifier(batch_id)
    identifier(feature_version)
    variables = dict(
        batch_id=batch_id,
        feature_version=feature_version,
        force_rebuild=force,
        **{k: v for k, v in feature_config.items() if k != "version"},
    )
    args = [
        sys.executable,
        "-m",
        "credit_warehouse.dbt_runner",
        "build",
        "--project-dir",
        str(ROOT / "dbt"),
        "--profiles-dir",
        str(ROOT / "dbt"),
        "--vars",
        json.dumps(variables),
    ]
    env = os.environ.copy()
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    from .warehouse import initialize

    definition = dict(
        parameters={k: v for k, v in feature_config.items() if k != "version"},
        contracts=sha256(CONFIG_DIR / "sources.yml"),
        dictionary=sha256(CONFIG_DIR / "features.yml"),
        sql={},
    )
    for folder in ["models/staging", "models/intermediate", "macros"]:
        for path in sorted((ROOT / "dbt" / folder).glob("*.sql")):
            definition["sql"][str(path.relative_to(ROOT / "dbt"))] = sha256(path)
    path = ROOT / "dbt/models/marts/mart_application_features.sql"
    definition["sql"][path.name] = sha256(path)
    encoded = json.dumps(definition, sort_keys=True)
    digest = hashlib.sha256(encoded.encode()).hexdigest()
    with connect() as conn:
        if not conn.execute("select pg_try_advisory_lock(hashtext('credit_warehouse_build'))").fetchone()[0]:
            raise RuntimeError("Another dbt build is active")
        initialize(conn)
        previous = conn.execute(
            "select definition_sha256 from ops.feature_definitions where feature_version=%s",
            (feature_version,),
        ).fetchone()
        if previous and previous[0] != digest:
            relation = conn.execute("select to_regclass('gold.mart_application_features')").fetchone()[0]
            published = (
                relation
                and conn.execute(
                    "select exists(select 1 from gold.mart_application_features where feature_version=%s)",
                    (feature_version,),
                ).fetchone()[0]
            )
            if published:
                raise ValueError("Feature logic/config changed; choose a new FEATURE_VERSION")
            # A definition with no materialized rows has never been published or exported.
            conn.execute("delete from ops.feature_definitions where feature_version=%s", (feature_version,))
        conn.execute(
            "insert into ops.feature_definitions(feature_version,definition_sha256,definition) "
            "values(%s,%s,%s::jsonb) on conflict do nothing",
            (feature_version, digest, encoded),
        )
        conn.commit()
        # The session lock spans all dbt statements, including its independent worker connections.
        subprocess.run(args, env=env, check=True)
        target_path = Path(env.get("DBT_TARGET_PATH", ROOT / "dbt/target"))
        archive = OUTPUT_DIR / "dbt" / (batch_id or "latest") / feature_version
        archive.mkdir(parents=True, exist_ok=True)
        for filename in ["run_results.json", "manifest.json"]:
            temporary=archive / f"{filename}.tmp"
            shutil.copyfile(target_path / filename,temporary)
            temporary.replace(archive / filename)
        if docs:
            subprocess.run(args[:3] + ["docs", "generate"] + args[4:], env=env, check=True)


def quality(batch_id: str, feature_version=None):
    feature_version = feature_version or settings()["features"]["version"]
    names = [f["name"] for f in features()]
    with connect() as conn:
        frame = query_frame(
            conn,
            "select * from gold.mart_application_features "
            "where source_batch_id=%s and feature_version=%s order by dataset,case_id",
            (batch_id, feature_version),
        )
        expected = conn.execute(
            "select count(*) from ops.batch_cases where batch_id=%s", (batch_id,)
        ).fetchone()[0]
        if frame.empty or len(frame) != expected or frame.duplicated(["dataset", "case_id"]).any():
            raise ValueError(f"Gold cardinality mismatch: {len(frame)} / expected {expected}")
        numeric = frame[names].astype(float)
        import numpy as np

        if np.isinf(numeric.to_numpy()).any():
            raise ValueError("Infinite feature values")
        if "target" in frame.columns:
            raise ValueError("Target leaked into feature mart")
        rates = numeric.isna().mean().to_dict()
        config = yaml.safe_load((CONFIG_DIR / "quality.yml").read_text())
        failures = {
            name: rates[name]
            for name, maximum in config["hard_max_null_rate"].items()
            if rates[name] > maximum
        }
        observed, eligible, unknown = conn.execute(
            """select count(*), count(*) filter(where p.event_at<=a.date_decision
               and (p.source_available_at is null or p.source_available_at<=
                    (a.date_decision::timestamp at time zone %s))),
               count(*) filter(where p.source_available_at is null)
               from silver.stg_previous p join silver.stg_applications a using(batch_id,dataset,case_id)
               where p.batch_id=%s""",
            (settings()["features"]["cutoff_timezone"], batch_id),
        ).fetchone()
        by_reason = conn.execute(
            """select exclusion_reason,count(*),count(*) filter(where source_available_at is null)
               from silver.stg_bureau where batch_id=%s group by exclusion_reason""",
            (batch_id,),
        ).fetchall()
        rejected = {reason: n for reason, n, _ in by_reason if reason is not None}
        accepted = sum(n for reason, n, _ in by_reason if reason is None)
        if accepted != frame["bureau_contract_count"].sum():
            raise ValueError("Silver/Gold bureau count mismatch. Check the feature version and rebuild.")
        lineage = dict(
            previous=dict(
                observed_rows=observed, eligible_rows=eligible, excluded_rows=observed - eligible,
                unknown_availability_rows=unknown,
            ),
            bureau=dict(
                observed_rows=sum(n for _, n, _ in by_reason),
                eligible_rows=accepted,
                excluded_rows=sum(rejected.values()),
                unknown_availability_rows=sum(n for _, _, n in by_reason),
                exclusion_reasons=rejected,
                applications_with_history=int((frame["bureau_contract_count"] > 0).sum()),
            ),
        )
    if frame["availability_assumed"].isna().any():
        raise ValueError("Missing availability metadata in feature mart")
    assumed = int(frame["availability_assumed"].sum())
    report = dict(
        batch_id=batch_id,
        feature_version=feature_version,
        rows=len(frame),
        expected_rows=expected,
        feature_count=len(names),
        null_rates=rates,
        warnings=[name for name, rate in rates.items() if rate >= config["warn_null_rate"]],
        failures=failures,
        temporal_filters=lineage,
        availability=dict(assumed_rows=assumed, timestamped_rows=len(frame) - assumed),
    )
    write_json(OUTPUT_DIR / f"quality/{batch_id}.json", report)
    if failures:
        raise ValueError(f"Null-rate quality gate failed: {failures}")
    return report


def export(batch_id: str, feature_version=None) -> Path:
    feature_version = feature_version or settings()["features"]["version"]
    identifier(batch_id)
    identifier(feature_version)
    quality(batch_id, feature_version)
    destination = OUTPUT_DIR / "features" / batch_id / feature_version
    destination.mkdir(parents=True, exist_ok=True)
    columns = METADATA + [f["name"] for f in features()]
    with connect() as conn:
        frame = query_frame(
            conn,
            sql.SQL(
                "select {} from gold.mart_application_features "
                "where source_batch_id=%s and feature_version=%s order by dataset,case_id"
            ).format(sql.SQL(",").join(map(sql.Identifier, columns))),
            (batch_id, feature_version),
        )
        labels = query_frame(
            conn,
            "select dataset,case_id,target from silver.stg_labels where batch_id=%s order by dataset,case_id",
            (batch_id,),
        )
    # Deterministic serialization: no run timestamp is included in the feature file.
    frame.to_csv(destination / "features.csv.tmp", index=False, float_format="%.12g")
    (destination / "features.csv.tmp").replace(destination / "features.csv")
    labels.to_csv(destination / "labels.csv.tmp", index=False)
    (destination / "labels.csv.tmp").replace(destination / "labels.csv")
    write_json(
        destination / "manifest.json",
        dict(
            batch_id=batch_id,
            feature_version=feature_version,
            rows=len(frame),
            features=[f["name"] for f in features()],
            features_sha256=sha256(destination / "features.csv"),
            labels_sha256=sha256(destination / "labels.csv"),
            dictionary_sha256=sha256(CONFIG_DIR / "features.yml"),
        ),
    )
    LOG.info("exported %s rows x %s features to %s", len(frame), len(features()), destination)
    return destination


def read_export(directory: Path, with_labels=False):
    directory = Path(directory)
    manifest = json.loads((directory / "manifest.json").read_text())
    if sha256(directory / "features.csv") != manifest["features_sha256"]:
        raise ValueError("Feature export checksum mismatch")
    frame = pd.read_csv(directory / "features.csv")
    expected = METADATA + manifest["features"]
    if frame.columns.tolist() != expected or "target" in frame.columns:
        raise ValueError("Feature export schema mismatch / target leakage")
    if frame.duplicated(["dataset", "case_id"]).any() or len(frame) != manifest["rows"]:
        raise ValueError("Feature export cardinality mismatch")
    if with_labels:
        if sha256(directory / "labels.csv") != manifest["labels_sha256"]:
            raise ValueError("Label checksum mismatch")
        labels = pd.read_csv(directory / "labels.csv")
        frame = frame.merge(labels, on=["dataset", "case_id"], how="inner", validate="one_to_one")
    return frame, manifest
