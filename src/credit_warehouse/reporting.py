from __future__ import annotations

import json

import pandas as pd

from .settings import OUTPUT_DIR, ROOT, connect, features, identifier, settings, write_json
from .transform import query_frame


def report(batch_id, model_version):
    identifier(batch_id)
    identifier(model_version)
    model_dir = OUTPUT_DIR / "models" / model_version
    metadata = json.loads((model_dir / "metadata.json").read_text())
    metrics = json.loads((model_dir / "metrics.json").read_text())
    quality = json.loads((OUTPUT_DIR / "quality" / f"{batch_id}.json").read_text())
    if quality["feature_version"] != metadata["feature_version"]:
        raise ValueError("Re-export the scoring batch with the model's feature version before reporting")
    config = settings()["dashboard"]
    destination = OUTPUT_DIR / "reports"
    destination.mkdir(parents=True, exist_ok=True)
    with connect() as conn:
        conn.execute("analyze gold.mart_application_features")
        conn.execute("analyze gold.application_scores")
        portfolio = query_frame(
            conn,
            "select * from gold.mart_portfolio_weekly where feature_version=%s order by dataset,week_num",
            (metadata["feature_version"],),
        )
        bands = query_frame(
            conn,
            "select * from gold.mart_score_bands where model_version=%s order by dataset,mean_pd",
            (model_version,),
        )
        runs = query_frame(
            conn,
            "select batch_id,status,stage,started_at,finished_at from ops.pipeline_runs "
            "order by started_at desc limit %s",
            (config["recent_runs"],),
        )
    portfolio.to_csv(destination / "portfolio_weekly.csv", index=False)
    bands.to_csv(destination / "score_bands.csv", index=False)
    data = dict(
        batch_id=batch_id,
        model_version=model_version,
        metadata=metadata,
        metrics=metrics,
        quality=quality,
        features=features(),
        settings=config,
        portfolio=json.loads(portfolio.to_json(orient="records", date_format="iso")),
        bands=json.loads(bands.to_json(orient="records")),
        runs=json.loads(runs.to_json(orient="records", date_format="iso")),
        deciles=json.loads(pd.read_csv(model_dir / "score_deciles.csv").to_json(orient="records")),
        weekly=json.loads(pd.read_csv(model_dir / "weekly_metrics.csv").to_json(orient="records")),
        coefficients=json.loads(pd.read_csv(model_dir / "coefficients.csv").to_json(orient="records")),
    )
    write_json(destination / "dashboard_data.json", data)
    # Escape closing script tags from any upstream text, even though source data is numeric here.
    payload = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c")
    template = (ROOT / "dashboard/template.html").read_text(encoding="utf-8")
    (destination / "index.html").write_text(template.replace("__DASHBOARD_DATA__", payload), encoding="utf-8")
    return destination / "index.html"
