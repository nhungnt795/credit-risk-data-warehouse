"""Behavioral warehouse tests. Only run against a dedicated *_test or *_ci DB."""

from __future__ import annotations

import json
import os
import shutil
from datetime import date, timedelta

import pandas as pd
import pytest
import yaml
from psycopg.errors import UniqueViolation

from credit_warehouse import modeling, reporting, transform
from credit_warehouse import settings as config_module
from credit_warehouse.ingest import ingest
from credit_warehouse.settings import connect, contracts, settings, sha256, write_json
from credit_warehouse.warehouse import load

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.getenv("RUN_INTEGRATION_TESTS") != "1", reason="Requires disposable PostgreSQL"),
]


def make_source(root):
    directory = root / "train"
    directory.mkdir(parents=True)
    specs = contracts()
    rows = {name: [] for name in specs}
    for week in range(24):
        for index in range(10):
            case = week * 10 + index
            decision = date(2020, 1, 1) + timedelta(weeks=week)
            rows["base"].append(
                dict(case_id=case, date_decision=str(decision), week_num=week, target=index % 2)
            )
            rows["static"].append(
                dict(case_id=case, **{k: 100 for k in specs["static"]["columns"] if k != "case_id"})
            )
            for person in range(2):
                rows["person"].append(
                    dict(
                        case_id=case,
                        num_group1=person,
                        birth_date="1980-01-01",
                        employment_start="2010-01-01",
                        income=1000,
                    )
                )
            for group, days, amount, availability in [
                (0, -10, 100, None),
                (1, -100, 200, None),
                (2, 1, 999, None),
                (3, -20, 888, str(decision + timedelta(days=1))),
                (4, -20, 777, str(decision) + "T12:00:00+00:00"),
            ]:
                rows["previous"].append(
                    dict(
                        case_id=case,
                        num_group1=group,
                        created_at=str(decision + timedelta(days=days)),
                        credit_amount=amount,
                        annuity=10,
                        source_available_at=availability,
                    )
                )
            for group in range(3):
                rows["bureau"].append(
                    dict(
                        case_id=case,
                        num_group1=group,
                        # Use real CSV headers, independent of the mapping being tested.
                        dateofcredstart_739D=str(decision - timedelta(days=60)) if group != 2 else None,
                        dateofcredstart_181D=str(decision - timedelta(days=500)) if group == 0 else None,
                        lastupdate_1112D=str(decision + timedelta(days=1 if group == 1 else -1)),
                        lastupdate_388D=str(decision - timedelta(days=2)) if group == 0 else None,
                        dateofrealrepmt_138D=str(decision - timedelta(days=90)) if group == 0 else None,
                        active_outstanding=100,
                        active_debt_fallback=999,
                        closed_outstanding=50 if group == 0 else None,
                        active_overdue=10,
                        closed_overdue=0 if group == 0 else None,
                        active_max_dpd=5,
                        closed_max_dpd=2 if group == 0 else None,
                    )
                )
            # These observations are in the past, but none may affect the aggregates.
            for group, (start, close, updated) in enumerate(
                [(-5, -10, -1), (-30, -1, -2), (-5, None, -1)], start=3
            ):
                rows["bureau"].append(dict(
                    case_id=case, num_group1=group, closed_outstanding=600,
                    dateofcredstart_181D=str(decision + timedelta(days=start)),
                    dateofrealrepmt_138D=str(decision + timedelta(days=close)) if close is not None else None,
                    lastupdate_388D=str(decision + timedelta(days=updated)),
                ))
            for group, (updated, available) in enumerate(
                [(-40, None), (-1, str(decision) + "T01:00:00+00:00")], start=6
            ):
                rows["bureau"].append(dict(
                    case_id=case, num_group1=group, active_outstanding=800,
                    dateofcredstart_739D=str(decision - timedelta(days=30)),
                    lastupdate_1112D=str(decision + timedelta(days=updated)),
                    source_available_at=available,
                ))
    for name, spec in specs.items():
        frame = pd.DataFrame(rows[name]).rename(columns=spec["columns"])
        frame.to_csv(directory / spec["pattern"].format(dataset="train").replace("*", "0"), index=False)


@pytest.fixture(autouse=True)
def isolated_warehouse(tmp_path, monkeypatch):
    with connect() as conn:
        if not conn.info.dbname.endswith(("_test", "_ci")):
            pytest.fail("Refusing destructive integration test outside a *_test / *_ci database")
        conn.execute("drop schema if exists gold cascade")
        conn.execute("drop schema if exists silver cascade")
        conn.execute("drop schema if exists bronze cascade")
        conn.execute("drop schema if exists ops cascade")
    output = tmp_path / "outputs"
    for module in [transform, modeling, reporting]:
        monkeypatch.setattr(module, "OUTPUT_DIR", output)
    return output


def test_end_to_end_temporal_grain_idempotency_and_correction(tmp_path, monkeypatch, isolated_warehouse):
    output = isolated_warehouse
    raw, bronze = tmp_path / "raw", tmp_path / "bronze"
    make_source(raw)
    batch = "fixture-a"
    directory = ingest(batch, sample_size=0, raw_dir=raw, bronze_dir=bronze)
    load(batch, bronze)
    transform.build(batch)
    export_dir = transform.export(batch)
    before = sha256(export_dir / "features.csv")
    frame, manifest = transform.read_export(export_dir)
    assert len(frame) == 240
    assert manifest["features"] == [f["name"] for f in config_module.features()]
    assert frame.availability_assumed.all()
    assert (frame.previous_application_count == 2).all()  # future + late arrival excluded
    assert (frame.previous_credit_amount_sum == 300).all()
    assert (frame.bureau_contract_count == 2).all()  # two slots, no join multiplication
    assert (frame.bureau_active_contract_count == 1).all()
    assert (frame.bureau_outstanding_sum == 150).all()  # fallback not added a second time
    assert (frame.days_since_latest_bureau_credit == 60).all()
    audit = json.loads((output / "quality" / f"{batch}.json").read_text())["temporal_filters"]["bureau"]
    assert audit["eligible_rows"] == 2 * len(frame)
    assert audit["exclusion_reasons"] == dict.fromkeys(
        ["future_snapshot", "missing_start", "start_after_close", "close_after_snapshot",
         "missing_close", "start_after_snapshot", "late_availability"],
        len(frame),
    )
    assert (frame.person_count == 2).all()
    assert "target" not in frame
    with connect() as conn:
        computed_before = conn.execute(
            "select min(computed_at),max(computed_at) from gold.mart_application_features"
        ).fetchone()
        # Simulate an already activated legacy batch. A no-op load must migrate its aliases once.
        conn.execute("alter table bronze.bureau rename column closed_start_date to active_start")
        conn.execute("alter table bronze.bureau rename column active_start_date to closed_start")
    load(batch, bronze)
    with connect() as conn:
        assert conn.execute(
            "select count(*) from bronze.bureau b join bronze.base a using(batch_id,dataset,case_id) "
            "where b.num_group1='0' and a.date_decision::date-b.active_start_date::date=60 "
            "and a.date_decision::date-b.closed_start_date::date=500"
        ).fetchone()[0] == len(frame)
    transform.build(batch)
    assert before == sha256(transform.export(batch) / "features.csv")
    with connect() as conn:
        assert (
            computed_before
            == conn.execute(
                "select min(computed_at),max(computed_at) from gold.mart_application_features"
            ).fetchone()
        )
    model_dir = modeling.train(export_dir, model_version="fixture-lr")
    model_hash = sha256(model_dir / "model.joblib")
    assert modeling.train(export_dir, model_version="fixture-lr") == model_dir
    assert sha256(model_dir / "model.joblib") == model_hash
    modeling.score(export_dir, "fixture-lr")
    with connect() as conn:
        scores_before = conn.execute(
            "select count(*),min(scored_at),max(scored_at) from gold.application_scores"
        ).fetchone()
    modeling.score(export_dir, "fixture-lr")
    with connect() as conn:
        assert (
            scores_before
            == conn.execute(
                "select count(*),min(scored_at),max(scored_at) from gold.application_scores"
            ).fetchone()
        )
    assert reporting.report(batch, "fixture-lr").exists()
    # A malicious export cannot introduce target even when its checksum is recomputed.
    tampered = tmp_path / "tampered-export"
    shutil.copytree(export_dir, tampered)
    leaked = pd.read_csv(tampered / "features.csv").assign(target=1)
    leaked.to_csv(tampered / "features.csv", index=False)
    bad_manifest = json.loads((tampered / "manifest.json").read_text())
    bad_manifest["features_sha256"] = sha256(tampered / "features.csv")
    write_json(tampered / "manifest.json", bad_manifest)
    with pytest.raises(ValueError, match="schema mismatch"):
        modeling.score(tampered, "fixture-lr")
    # Configurability does not allow mutating a published feature definition.
    with monkeypatch.context() as patch:
        changed = settings()
        changed["features"]["lookback_days"] += 1
        patch.setattr(transform, "settings", lambda: changed)
        with pytest.raises(ValueError, match="Feature logic/config changed"):
            transform.build(batch)

    # A new complete snapshot of one case removes all history for that case.
    corrected = bronze / "fixture-correction"
    shutil.copytree(directory, corrected)
    meta = json.loads((corrected / "manifest.json").read_text())
    meta["batch_id"] = "fixture-correction"
    selection = pd.read_csv(corrected / "case_selection.csv").head(1)
    selection.to_csv(corrected / "case_selection.csv", index=False)
    meta["selected_cases"] = 1
    meta["selection_sha256"] = sha256(corrected / "case_selection.csv")
    for name, item in meta["groups"].items():
        source = pd.read_csv(corrected / item["file"])
        source = source.head(1) if name in {"base", "static"} else source.head(0)
        source.to_csv(corrected / item["file"], index=False)
        item.update(rows=len(source), sha256=sha256(corrected / item["file"]))
    write_json(corrected / "manifest.json", meta)
    load("fixture-correction", bronze)
    transform.build("fixture-correction")
    with connect() as conn:
        assert conn.execute("select count(*) from gold.mart_application_features").fetchone()[0] == 240
        assert conn.execute(
            "select previous_application_count,bureau_contract_count "
            "from gold.mart_application_features where case_id=0"
        ).fetchone() == (0, 0)
        assert (
            conn.execute(
                "select count(*) from gold.mart_application_features "
                "where source_batch_id='fixture-correction'"
            ).fetchone()[0]
            == 1
        )
    # Exact historical backfill from immutable batch A recovers the previous feature values.
    transform.build(batch)
    assert before == sha256(transform.export(batch) / "features.csv")

    # Duplicate source keys abort the entire batch rather than silently deduplicating balances.
    invalid = bronze / "fixture-duplicate"
    shutil.copytree(corrected, invalid)
    meta["batch_id"] = "fixture-duplicate"
    source = pd.read_csv(invalid / "static.csv")
    pd.concat([source, source]).to_csv(invalid / "static.csv", index=False)
    meta["groups"]["static"].update(rows=2, sha256=sha256(invalid / "static.csv"))
    write_json(invalid / "manifest.json", meta)
    with pytest.raises(UniqueViolation):
        load("fixture-duplicate", bronze)
    with connect() as conn:
        assert (
            conn.execute(
                "select count(*) from ops.ingestion_batches where batch_id='fixture-duplicate'"
            ).fetchone()[0]
            == 0
        )


def test_renamed_sources_and_per_case_availability(tmp_path, monkeypatch, isolated_warehouse):
    raw, bronze = tmp_path / "raw", tmp_path / "bronze"
    make_source(raw)
    config = tmp_path / "config"
    shutil.copytree(config_module.CONFIG_DIR, config)
    monkeypatch.setattr(config_module, "CONFIG_DIR", config)
    monkeypatch.setattr(transform, "CONFIG_DIR", config)
    monkeypatch.setenv("FEATURE_VERSION", "alternate")
    specs = contracts()
    missing = {"base": 0, "static": 1, "person": 2, "previous": 3, "bureau": 4}
    for name, spec in specs.items():
        path = next((raw / "train").glob(spec["pattern"].format(dataset="train")))
        df = pd.read_csv(path)
        if name != "base":
            df = df[df.case_id != 6].copy()  # No contributing history is not a missing timestamp.
        if name == "person":
            df.loc[df.num_group1 == 1, spec["columns"]["income"]] = 2500
        if "source_available_at" not in df:
            df["source_available_at"] = None
        df["source_available_at"] = df.source_available_at.fillna("2019-12-31T12:00:00Z")
        df.loc[df.case_id == missing[name], "source_available_at"] = None
        if name == "previous":
            # Future application rejected by SQL, so its missing timestamp must not affect case 5.
            df.loc[(df.case_id == 5) & (df.num_group1 == 2), "source_available_at"] = None
        aliases = {"case_id": f"{name}_id"}
        if name == "base":
            aliases.update(week_num="OBS_WEEK", date_decision="decided_on", target="outcome")
        rename = {spec["columns"][key]: value for key, value in aliases.items()}
        spec["columns"].update(aliases)
        spec["availability_column"] = "published_at"
        df.rename(columns={**rename, "source_available_at": "published_at"}).to_csv(path, index=False)
    project = settings()
    project["features"]["applicant_group_id"] = 1
    project["dashboard"]["recent_runs"] = 1
    dictionary = {"features": config_module.features()[:-1]}
    for file, value in [("project", project), ("sources", specs), ("features", dictionary)]:
        (config / f"{file}.yml").write_text(yaml.safe_dump(value), encoding="utf-8")
    batch = "renamed"
    ingest(batch, sample_size=0, start="2020-01-01", end="2020-06-30", raw_dir=raw, bronze_dir=bronze)
    load(batch, bronze)
    transform.build(batch)
    export = transform.export(batch)
    frame, manifest = transform.read_export(export)
    assert frame.loc[frame.availability_assumed, "case_id"].tolist() == sorted(missing.values())
    assert frame.loc[frame.case_id != 6, "applicant_income"].eq(2500).all()
    assert frame.loc[frame.case_id == 6, "person_count"].item() == 0
    assert frame.loc[frame.case_id == 5, "previous_application_count"].item() == 2
    assert len(manifest["features"]) == len(dictionary["features"])
    modeling.train(export, "custom-model")
    modeling.score(export, "custom-model")
    with connect() as conn:
        conn.execute(
            "insert into ops.pipeline_runs(run_id,batch_id,status,stage) "
            "values ('a','renamed','success','complete'),('b','renamed','success','complete')"
        )
    report = reporting.report(batch, "custom-model")
    payload = json.loads((report.parent / "dashboard_data.json").read_text())
    assert payload["quality"]["availability"] == {
        "assumed_rows": len(missing), "timestamped_rows": len(frame) - len(missing)
    }
    assert payload["quality"]["feature_count"] == len(dictionary["features"])
    assert len(payload["runs"]) == project["dashboard"]["recent_runs"]
    assert "30 feature</h2>" not in report.read_text()
    specs["base"]["columns"]["week_num"] = "different_week"
    (config / "sources.yml").write_text(yaml.safe_dump(specs))
    with pytest.raises(ValueError, match="mapping changed"):
        load(batch, bronze)
