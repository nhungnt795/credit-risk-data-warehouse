from __future__ import annotations

import hashlib
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score, roc_curve
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, StandardScaler

from .settings import OUTPUT_DIR, connect, identifier, settings, sha256, write_json
from .transform import read_export


def signed_log1p(values):
    return np.sign(values) * np.log1p(np.abs(values))


def temporal_split(frame: pd.DataFrame, gap_weeks=None, config=None):
    config = config or settings()["model"]
    gap_weeks = config["gap_weeks"] if gap_weeks is None else gap_weeks
    weeks = np.sort(frame.week_num.unique())
    if len(weeks) < config["min_weeks"] or gap_weeks < 0:
        raise ValueError("Insufficient weeks or negative gap")
    cut1 = int(len(weeks) * config["train_fraction"])
    cut2 = int(len(weeks) * (config["train_fraction"] + config["validation_fraction"]))
    if cut1 <= gap_weeks or cut2 - cut1 <= gap_weeks:
        raise ValueError("Temporal blocks too small for the requested gap")
    blocks = dict(
        train=weeks[: cut1 - gap_weeks], validation=weeks[cut1 : cut2 - gap_weeks], holdout=weeks[cut2:]
    )
    result = {name: frame[frame.week_num.isin(block)].copy() for name, block in blocks.items()}
    for name, data in result.items():
        if data.empty or data.target.nunique() != 2 or not data.target.isin([0, 1]).all():
            raise ValueError(f"{name} must contain both binary target classes")
    if not (
        result["train"].date_decision.max() < result["validation"].date_decision.min()
        and result["validation"].date_decision.max() < result["holdout"].date_decision.min()
    ):
        raise ValueError("Date/week blocks overlap")
    return result


def metrics(y, prediction):
    if len(set(y)) < 2:
        return dict(
            rows=len(y),
            defaults=int(np.sum(y)),
            default_rate=float(np.mean(y)),
            auc=None,
            ks=None,
            gini=None,
            average_precision=None,
            brier=None,
        )
    fpr, tpr, _ = roc_curve(y, prediction)
    auc = float(roc_auc_score(y, prediction))
    return dict(
        rows=len(y),
        defaults=int(np.sum(y)),
        default_rate=float(np.mean(y)),
        auc=auc,
        ks=float(np.max(tpr - fpr)),
        gini=2 * auc - 1,
        average_precision=float(average_precision_score(y, prediction)),
        brier=float(brier_score_loss(y, prediction)),
    )


def risk_band(prediction, config=None):
    config = config or settings()["scoring"]
    return np.select(
        [prediction < t for t in config["risk_pd_thresholds"]],
        config["risk_labels"][:-1],
        default=config["risk_labels"][-1],
    )


def credit_score(prediction, config=None):
    config = config or settings()["scoring"]
    p = np.clip(prediction, config["probability_epsilon"], 1 - config["probability_epsilon"])
    return config["base_score"] + config["points_to_double_odds"] / np.log(2) * np.log(
        ((1 - p) / p) / config["base_good_bad_odds"]
    )


def train(directory: Path, model_version=None, gap_weeks=None):
    config = settings()
    model_config = config["model"].copy()
    gap_weeks = model_config["gap_weeks"] if gap_weeks is None else gap_weeks
    frame, manifest = read_export(directory, with_labels=True)
    frame = frame[frame.dataset == "train"].copy()
    feature_names = manifest["features"]
    signature = hashlib.sha256(
        json.dumps(
            dict(
                features=manifest["features_sha256"],
                labels=manifest["labels_sha256"],
                dictionary=manifest["dictionary_sha256"],
                feature_version=manifest["feature_version"],
                gap_weeks=gap_weeks,
                model_config=model_config,
                scoring_config=config["scoring"],
                implementation=sha256(Path(__file__)),
            ),
            sort_keys=True,
        ).encode()
    ).hexdigest()
    model_version = model_version or f"lr-{signature[:12]}"
    identifier(model_version)
    destination = OUTPUT_DIR / "models" / model_version
    if (destination / "metadata.json").exists():
        metadata = json.loads((destination / "metadata.json").read_text())
        if metadata["training_signature"] != signature:
            raise ValueError("model_version already exists with different training inputs; use a new version")
        if sha256(destination / "model.joblib") != metadata["artifact_sha256"]:
            raise ValueError("Model artifact corrupted")
        return destination
    blocks = temporal_split(frame, gap_weeks)
    model = Pipeline(
        [
            (
                "log",
                FunctionTransformer(
                    signed_log1p if model_config["signed_log_transform"] else None,
                    feature_names_out="one-to-one",
                ),
            ),
            (
                "impute",
                SimpleImputer(
                    strategy=model_config["impute_strategy"],
                    add_indicator=model_config["add_missing_indicators"],
                    keep_empty_features=True,
                ),
            ),
            ("scale", StandardScaler()),
            (
                "lr",
                LogisticRegression(
                    C=model_config["regularization_c"],
                    max_iter=model_config["max_iterations"],
                    random_state=model_config["random_seed"],
                ),
            ),
        ]
    )
    model.fit(blocks["train"][feature_names], blocks["train"].target.astype(int))
    if model.named_steps["lr"].n_iter_[0] >= model_config["max_iterations"]:
        raise RuntimeError("Logistic regression did not converge")
    destination.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, destination / "model.joblib", compress=3)
    result, deciles, weekly = {}, [], []
    train_pd = model.predict_proba(blocks["train"][feature_names])[:, 1]
    cutpoints = np.unique(np.quantile(train_pd, np.linspace(0, 1, model_config["decile_count"] + 1))[1:-1])
    edges = np.r_[-np.inf, cutpoints, np.inf]
    split_ranges = {}
    for name, data in blocks.items():
        prediction = model.predict_proba(data[feature_names])[:, 1]
        result[name] = metrics(data.target, prediction)
        split_ranges[name] = dict(
            min_week=int(data.week_num.min()),
            max_week=int(data.week_num.max()),
            min_date=str(data.date_decision.min()),
            max_date=str(data.date_decision.max()),
        )
        scored = data.assign(
            pd=prediction,
            score=credit_score(prediction),
            score_decile=pd.cut(prediction, edges, labels=False, include_lowest=True) + 1,
        )
        for band, group in scored.groupby("score_decile", observed=True):
            deciles.append(
                dict(
                    split=name,
                    decile=int(band),
                    applications=len(group),
                    defaults=int(group.target.sum()),
                    default_rate=float(group.target.mean()),
                    mean_pd=float(group.pd.mean()),
                    mean_score=float(group.score.mean()),
                )
            )
        for week, group in scored.groupby("week_num"):
            weekly.append(dict(split=name, week_num=int(week), **metrics(group.target, group.pd)))
    names = model[:-1].get_feature_names_out(feature_names)
    pd.DataFrame(dict(feature=names, coefficient=model.named_steps["lr"].coef_[0])).sort_values(
        "coefficient", key=abs, ascending=False
    ).to_csv(destination / "coefficients.csv", index=False)
    pd.DataFrame(deciles).to_csv(destination / "score_deciles.csv", index=False)
    pd.DataFrame(weekly).to_csv(destination / "weekly_metrics.csv", index=False)
    write_json(destination / "metrics.json", result)
    metadata = dict(
        model_version=model_version,
        feature_version=manifest["feature_version"],
        training_batch_id=manifest["batch_id"],
        training_signature=signature,
        training_features_sha256=manifest["features_sha256"],
        features=feature_names,
        gap_weeks=gap_weeks,
        split_ranges=split_ranges,
        model_config=model_config,
        scoring_config=config["scoring"],
        decile_cutpoints=cutpoints.tolist(),
        artifact_sha256=sha256(destination / "model.joblib"),
        limitations=[
            "True label availability/maturity is not supplied; gap is a sensitivity control.",
            "Public snapshot availability is assumed, not proven.",
            "PD is uncalibrated, and score bands are illustrative.",
        ],
    )
    write_json(destination / "metadata.json", metadata)
    return destination


def score(directory: Path, model_version, out_of_time_only=False):
    identifier(model_version)
    frame, manifest = read_export(directory)
    model_dir = OUTPUT_DIR / "models" / model_version
    metadata = json.loads((model_dir / "metadata.json").read_text())
    if out_of_time_only and (frame.date_decision <= metadata["split_ranges"]["train"]["max_date"]).any():
        raise ValueError("Out-of-time scoring requires decisions after the training cutoff")
    if (
        manifest["features"] != metadata["features"]
        or manifest["feature_version"] != metadata["feature_version"]
    ):
        raise ValueError("Model and feature versions/schema do not match")
    if sha256(model_dir / "model.joblib") != metadata["artifact_sha256"]:
        raise ValueError("Model artifact checksum mismatch")
    model = joblib.load(model_dir / "model.joblib")
    prediction = model.predict_proba(frame[metadata["features"]])[:, 1]
    out = frame[["dataset", "case_id", "feature_version", "source_batch_id", "feature_hash"]].copy()
    out["model_version"] = model_version
    out["pd"], out["score"], out["risk_band"] = (
        prediction,
        credit_score(prediction, metadata["scoring_config"]),
        risk_band(prediction, metadata["scoring_config"]),
    )
    with connect() as conn:
        conn.execute("select pg_advisory_xact_lock(hashtext('credit_warehouse_score'))")
        existing = conn.execute(
            "select artifact_sha256 from ops.model_registry where model_version=%s", (model_version,)
        ).fetchone()
        if existing and existing[0] != metadata["artifact_sha256"]:
            raise ValueError("Registered model version is immutable")
        conn.execute(
            """insert into ops.model_registry(model_version,feature_version,training_batch_id,
          artifact_sha256,metadata) values(%s,%s,%s,%s,%s::jsonb) on conflict(model_version) do nothing""",
            (
                model_version,
                metadata["feature_version"],
                metadata["training_batch_id"],
                metadata["artifact_sha256"],
                json.dumps(metadata),
            ),
        )
        with conn.cursor() as cursor:
            cursor.executemany(
                """insert into gold.application_scores(dataset,case_id,feature_version,
              source_batch_id,feature_hash,model_version,pd,score,risk_band)
              values(%s,%s,%s,%s,%s,%s,%s,%s,%s)
              on conflict(dataset,case_id,feature_version,model_version) do update set
              source_batch_id=excluded.source_batch_id,feature_hash=excluded.feature_hash,
              pd=excluded.pd,score=excluded.score,risk_band=excluded.risk_band,scored_at=now()
              where application_scores.feature_hash<>excluded.feature_hash
                 or application_scores.source_batch_id<>excluded.source_batch_id""",
                list(out.itertuples(index=False, name=None)),
            )
    path = OUTPUT_DIR / "scores" / manifest["batch_id"] / f"{model_version}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(path, index=False, float_format="%.12g")
    return path
