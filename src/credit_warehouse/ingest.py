from __future__ import annotations

import hashlib
import json
import logging
import shutil
import uuid
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd

from .settings import BRONZE_DIR, RAW_DIR, contracts, identifier, settings, sha256, write_json

LOG = logging.getLogger(__name__)


def select_cases(base: pd.DataFrame, sample_size: int, seed: int, columns=None) -> pd.DataFrame:
    """Exact, label-independent sample, proportional across all observed weeks."""
    columns = columns or contracts()["base"]["columns"]
    case, week_col = columns["case_id"], columns["week_num"]
    if base[case].isna().any() or base[case].duplicated().any():
        raise ValueError("base.case_id must be unique and non-null")
    if sample_size < 0:
        raise ValueError("sample_size must be >= 0 (0 means all)")
    if sample_size == 0 or sample_size >= len(base):
        return base.sort_values(case).copy()
    sizes = base.groupby(week_col, dropna=False).size()
    quota = sizes * sample_size / len(base)
    allocation = np.floor(quota).astype(int)
    remainder = sample_size - int(allocation.sum())
    for week in (quota - allocation).sort_values(ascending=False, kind="stable").index[:remainder]:
        allocation.loc[week] += 1
    ranked = base.assign(
        _rank=base[case].map(lambda value: hashlib.sha256(f"{seed}:{value}".encode()).hexdigest())
    )
    selected = [
        group.sort_values("_rank").head(int(allocation.loc[week]))
        for week, group in ranked.groupby(week_col, dropna=False)
    ]
    return pd.concat(selected).drop(columns="_rank").sort_values(case)


def mapping_digest(specs):
    mapping = {name: [spec["columns"], spec.get("availability_column")] for name, spec in specs.items()}
    return hashlib.sha256(json.dumps(mapping, sort_keys=True).encode()).hexdigest()


def ingest(
    batch_id: str,
    dataset="train",
    sample_size=None,
    seed=None,
    start=None,
    end=None,
    raw_dir: Path | None = None,
    bronze_dir: Path | None = None,
) -> Path:
    identifier(batch_id)
    config = settings()["ingestion"]
    sample_size = config["sample_size"] if sample_size is None else sample_size
    seed = config["seed"] if seed is None else seed
    if dataset not in config["datasets"]:
        raise ValueError(f"dataset must be in {config['datasets']}")
    raw_dir = Path(raw_dir or RAW_DIR) / dataset
    bronze_dir = Path(bronze_dir or BRONZE_DIR)
    destination = bronze_dir / batch_id
    options = dict(dataset=dataset, sample_size=sample_size, seed=seed, start=start, end=end)
    specs = contracts()
    source_files = {
        name: sorted(raw_dir.glob(spec["pattern"].format(dataset=dataset))) for name, spec in specs.items()
    }
    if any(not paths for paths in source_files.values()):
        raise FileNotFoundError(f"Missing one of the five source groups in {raw_dir}")
    if destination.exists():
        manifest = json.loads((destination / "manifest.json").read_text())
        if manifest["options"] != options:
            raise ValueError("Batch ID is immutable; use a new batch_id for different options")
        for name, paths in source_files.items():
            recorded = manifest["groups"][name]["sources"]
            if [p.name for p in paths] != [p["file"] for p in recorded]:
                raise ValueError("Source part list changed; use a new batch_id")
            for path, item in zip(paths, recorded, strict=True):
                if sha256(path) != item["sha256"]:
                    raise ValueError("Source bytes changed; use a new batch_id")
        verify_manifest(destination)
        LOG.info("bronze immutable batch reused: %s", batch_id)
        return destination
    columns = specs["base"]["columns"]
    # Keep raw headers in Bronze. Only the internal case selection uses canonical names.
    selection = {columns[key]: key for key in ("case_id", "date_decision", "week_num")}
    base = pd.read_csv(
        source_files["base"][0], usecols=list(selection),
        dtype={columns["case_id"]: "int64", columns["week_num"]: "int64"},
    )
    dates = pd.to_datetime(base[columns["date_decision"]], errors="raise")
    mask = dates.notna()
    if not mask.all():
        raise ValueError("Missing decision date")
    if start:
        mask &= dates >= pd.Timestamp(start)
    if end:
        mask &= dates <= pd.Timestamp(end)
    base = base.loc[mask]
    if base.empty:
        raise ValueError("No applications in the requested date range")
    chosen = select_cases(base, sample_size, seed, columns).rename(columns=selection)
    case_ids = set(chosen["case_id"])
    temporary = bronze_dir / f".building-{batch_id}-{uuid.uuid4().hex}"
    temporary.mkdir(parents=True)
    manifest = dict(
        format_version=2,
        mapping_sha256=mapping_digest(specs),
        batch_id=batch_id,
        options=options,
        created_at=datetime.now(UTC).isoformat(),
        selected_cases=len(case_ids),
        groups={},
    )
    try:
        chosen[list(selection.values())].to_csv(temporary / "case_selection.csv", index=False)
        for name, paths in source_files.items():
            out = temporary / f"{name}.csv"
            count = 0
            sources = []
            header = None
            for path in paths:
                LOG.info("streaming %s", path.name)
                current_header = pd.read_csv(path, nrows=0).columns.tolist()
                spec = specs[name]
                required = set(spec["columns"].values())
                if "availability_column" in spec:
                    required.add(spec["availability_column"])
                if dataset == "test" and name == "base":
                    required.discard(columns["target"])
                if not required.issubset(current_header):
                    raise ValueError(f"Missing required columns in {path}: {required - set(current_header)}")
                if header is not None and current_header != header:
                    raise ValueError(f"Schema drift across parts in {name}")
                header = current_header
                part_rows = 0
                for frame in pd.read_csv(
                    path, dtype=str, keep_default_na=False, chunksize=config["chunk_rows"]
                ):
                    frame = frame[frame[spec["columns"]["case_id"]].astype("int64").isin(case_ids)]
                    if not frame.empty:
                        frame.to_csv(out, mode="a", header=not out.exists(), index=False)
                        part_rows += len(frame)
                sources.append(
                    dict(
                        file=path.name,
                        bytes=path.stat().st_size,
                        sha256=sha256(path),
                        selected_rows=part_rows,
                    )
                )
                count += part_rows
            if not out.exists():
                pd.DataFrame(columns=header).to_csv(out, index=False)
            manifest["groups"][name] = dict(rows=count, sources=sources, file=out.name, sha256=sha256(out))
            LOG.info("bronze %s: %s rows", name, count)
        manifest["selection_sha256"] = sha256(temporary / "case_selection.csv")
        write_json(temporary / "manifest.json", manifest)
        temporary.rename(destination)
    except BaseException:
        shutil.rmtree(temporary)
        raise
    return destination


def verify_manifest(directory: Path):
    manifest = json.loads((directory / "manifest.json").read_text())
    if manifest["format_version"] >= 2 and manifest["mapping_sha256"] != mapping_digest(contracts()):
        raise ValueError("Source mapping changed; use a new batch_id")
    if sha256(directory / "case_selection.csv") != manifest["selection_sha256"]:
        raise ValueError("Selection checksum mismatch")
    for item in manifest["groups"].values():
        if sha256(directory / item["file"]) != item["sha256"]:
            raise ValueError(f"Bronze checksum mismatch: {item['file']}")
    return manifest
