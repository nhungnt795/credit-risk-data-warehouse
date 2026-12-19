from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path

import psycopg
import yaml

ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[2]))
CONFIG_DIR = Path(os.getenv("CONFIG_DIR", ROOT / "config"))
OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", ROOT / "outputs"))
BRONZE_DIR = Path(os.getenv("BRONZE_DIR", ROOT / "data/bronze"))
RAW_DIR = Path(os.getenv("RAW_DATA_DIR", ROOT / "data/raw/csv_files"))


def identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value):
        raise ValueError(f"Unsafe identifier: {value!r}")
    return value


def connect():
    if not os.getenv("DATABASE_URL"):
        raise ValueError("DATABASE_URL is required; configure .env or the process environment")
    return psycopg.connect(os.environ["DATABASE_URL"])


def contracts():
    sources = yaml.safe_load((CONFIG_DIR / "sources.yml").read_text(encoding="utf-8"))
    for name, spec in sources.items():
        columns = list(spec["columns"].values())
        availability = spec.get("availability_column", "source_available_at")
        if len(set(columns)) != len(columns) or availability in columns:
            raise ValueError(f"Ambiguous source mapping for {name}")
    return sources


def features():
    return yaml.safe_load((CONFIG_DIR / "features.yml").read_text(encoding="utf-8"))["features"]


def settings():
    value = yaml.safe_load((CONFIG_DIR / "project.yml").read_text(encoding="utf-8"))
    overrides = {
        ("ingestion", "sample_size"): ("SAMPLE_SIZE", int),
        ("ingestion", "seed"): ("SAMPLE_SEED", int),
        ("features", "version"): ("FEATURE_VERSION", str),
    }
    for (section, key), (env, converter) in overrides.items():
        if env in os.environ:
            value[section][key] = converter(os.environ[env])
    model = value["model"]
    if model["family"] != "logistic_regression":
        raise ValueError("Only logistic_regression is implemented; unsupported families are rejected")
    if (
        value["ingestion"]["chunk_rows"] <= 0
        or value["ingestion"]["sample_size"] < 0
        or model["regularization_c"] <= 0
        or model["max_iterations"] <= 0
        or model["decile_count"] < 2
    ):
        raise ValueError("Invalid ingestion/model numeric settings")
    if value["features"]["lookback_days"] <= 0:
        raise ValueError("lookback_days must be positive")
    group = value["features"]["applicant_group_id"]
    if type(group) is not int or group < 0:
        raise ValueError("applicant_group_id must be a non-negative integer")
    for key in ("recent_runs", "coefficient_limit"):
        limit = value["dashboard"][key]
        if type(limit) is not int or limit <= 0:
            raise ValueError(f"dashboard.{key} must be a positive integer")
    if not 0 < model["train_fraction"] < model["train_fraction"] + model["validation_fraction"] < 1:
        raise ValueError("Temporal split fractions must leave positive train/validation/holdout blocks")
    score = value["scoring"]
    if (
        score["risk_pd_thresholds"] != sorted(set(score["risk_pd_thresholds"]))
        or not all(0 < x < 1 for x in score["risk_pd_thresholds"])
        or len(score["risk_labels"]) != len(score["risk_pd_thresholds"]) + 1
    ):
        raise ValueError("Invalid risk thresholds / labels")
    return value


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, indent=2, ensure_ascii=False, default=str, allow_nan=False), encoding="utf-8"
    )
