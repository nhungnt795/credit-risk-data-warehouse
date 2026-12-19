from __future__ import annotations

import csv
import json
import logging
from pathlib import Path

from psycopg import sql

from .ingest import verify_manifest
from .settings import BRONZE_DIR, connect, contracts, identifier, sha256

LOG = logging.getLogger(__name__)

DDL = """
create schema if not exists ops;
create schema if not exists bronze;
create schema if not exists silver;
create schema if not exists gold;
create table if not exists ops.feature_definitions (
 feature_version text primary key, definition_sha256 text not null,
 definition jsonb not null, created_at timestamptz not null default now()
);
create table if not exists ops.ingestion_batches (
 batch_id text primary key, dataset text not null check(dataset in ('train','test')),
 manifest_sha256 text not null, manifest jsonb not null,
 loaded_at timestamptz not null default clock_timestamp()
);
create table if not exists ops.batch_cases (
 batch_id text references ops.ingestion_batches(batch_id), dataset text not null,
 case_id bigint not null, primary key(batch_id,dataset,case_id)
);
create index if not exists batch_cases_case on ops.batch_cases(dataset,case_id);
create table if not exists ops.pipeline_runs (
 run_id text primary key, batch_id text, status text not null, stage text,
 started_at timestamptz not null default clock_timestamp(), finished_at timestamptz, error text
);
create table if not exists ops.model_registry (
 model_version text primary key, feature_version text not null, training_batch_id text,
 artifact_sha256 text not null, metadata jsonb not null, created_at timestamptz not null default now()
);
create table if not exists gold.application_scores (
 dataset text not null, case_id bigint not null, feature_version text not null, model_version text not null
 references ops.model_registry(model_version), source_batch_id text not null,
 feature_hash text not null, pd double precision not null check(pd >= 0 and pd <= 1),
 score double precision not null, risk_band text not null,
 scored_at timestamptz not null default now(),
 primary key(dataset,case_id,feature_version,model_version)
);
"""


def initialize(conn):
    conn.execute(DDL)
    for name, spec in contracts().items():
        fields = [sql.SQL("{} text").format(sql.Identifier(col)) for col in spec["columns"]]
        key_cols = ["batch_id", "dataset"] + spec["keys"]
        # Raw key is text so the compound FK is checked explicitly below, before activation.
        statement = sql.SQL("""create table if not exists bronze.{} (
            batch_id text not null references ops.ingestion_batches(batch_id), dataset text not null,
            {}, source_available_at text, primary key({}))""").format(
            sql.Identifier(name), sql.SQL(",").join(fields), sql.SQL(",").join(map(sql.Identifier, key_cols))
        )
        conn.execute(statement)
        renames = spec.get("legacy_column_renames", {})
        if renames:
            conn.execute("select pg_advisory_xact_lock(hashtext('credit_warehouse_bronze_migration'))")
            columns = {
                row[0] for row in conn.execute(
                    "select column_name from information_schema.columns "
                    "where table_schema='bronze' and table_name=%s", (name,)
                )
            }
            for old, new in renames.items():
                if new not in spec["columns"] or (old in columns) == (new in columns):
                    raise ValueError(f"Ambiguous Bronze column migration for {name}: {old} -> {new}")
                if old in columns:
                    conn.execute(
                        sql.SQL("alter table bronze.{} rename column {} to {}").format(
                            sql.Identifier(name), sql.Identifier(old), sql.Identifier(new)
                        )
                    )
        conn.execute(
            sql.SQL("create index if not exists {} on bronze.{} (batch_id,dataset,(case_id::bigint))").format(
                sql.Identifier(f"{name}_numeric_case_lookup"), sql.Identifier(name)
            )
        )


def load(batch_id: str, bronze_dir: Path | None = None):
    identifier(batch_id)
    directory = Path(bronze_dir or BRONZE_DIR) / batch_id
    manifest = verify_manifest(directory)
    if manifest["batch_id"] != batch_id:
        raise ValueError("Manifest batch ID mismatch")
    dataset = manifest["options"]["dataset"]
    fingerprint = sha256(directory / "manifest.json")
    # All five groups and activation metadata commit atomically; failed COPY leaves no partial batch.
    with connect() as conn:
        conn.execute("select pg_advisory_xact_lock(hashtext('credit_warehouse_load'))")
        initialize(conn)
        existing = conn.execute(
            "select manifest_sha256 from ops.ingestion_batches where batch_id=%s", (batch_id,)
        ).fetchone()
        if existing:
            if existing[0] != fingerprint:
                raise ValueError("An activated batch cannot be mutated")
            LOG.info("load no-op: %s", batch_id)
            return
        conn.execute(
            "insert into ops.ingestion_batches(batch_id,dataset,manifest_sha256,manifest) "
            "values(%s,%s,%s,%s::jsonb)",
            (batch_id, dataset, fingerprint, json.dumps(manifest)),
        )
        with (directory / "case_selection.csv").open(newline="") as handle:
            cases = [int(r["case_id"]) for r in csv.DictReader(handle)]
        with conn.cursor().copy("copy ops.batch_cases(batch_id,dataset,case_id) from stdin") as copy:
            for case in cases:
                copy.write_row((batch_id, dataset, case))
        for name, spec in contracts().items():
            columns = ["batch_id", "dataset", *spec["columns"], "source_available_at"]
            availability = spec.get("availability_column", "source_available_at")
            statement = sql.SQL("copy bronze.{} ({}) from stdin").format(
                sql.Identifier(name), sql.SQL(",").join(map(sql.Identifier, columns))
            )
            n = 0
            with (directory / f"{name}.csv").open(newline="", encoding="utf-8") as handle:
                with conn.cursor().copy(statement) as copy:
                    for row in csv.DictReader(handle):
                        values = [row.get(raw) or None for raw in spec["columns"].values()]
                        copy.write_row([batch_id, dataset, *values, row.get(availability) or None])
                        n += 1
            if n != manifest["groups"][name]["rows"]:
                raise ValueError(f"Row count differs from manifest in {name}")
            orphan = conn.execute(
                sql.SQL("""select count(*) from bronze.{} r where batch_id=%s and
                not exists(select 1 from ops.batch_cases c where c.batch_id=r.batch_id
                  and c.dataset=r.dataset and c.case_id=r.case_id::bigint)""").format(sql.Identifier(name)),
                (batch_id,),
            ).fetchone()[0]
            if orphan:
                raise ValueError(f"Orphan keys in {name}: {orphan}")
            LOG.info("loaded %s: %s rows", name, n)
            # Planner statistics matter for casted raw keys and large, joined CSV snapshots.
            conn.execute(sql.SQL("analyze bronze.{}").format(sql.Identifier(name)))
        base_count = conn.execute(
            "select count(*) from bronze.base where batch_id=%s", (batch_id,)
        ).fetchone()[0]
        if base_count != len(cases):
            raise ValueError("Application count differs from selection")
