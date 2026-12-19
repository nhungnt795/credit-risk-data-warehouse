from __future__ import annotations

import argparse
import json
import logging
import os
import uuid
from pathlib import Path

from . import modeling, transform
from .ingest import ingest
from .settings import OUTPUT_DIR, connect, settings, write_json
from .warehouse import initialize, load

LOG = logging.getLogger(__name__)


def run_pipeline(args):
    run_id = uuid.uuid4().hex
    stage = "initialize"
    with connect() as lock:
        if not lock.execute("select pg_try_advisory_lock(hashtext('credit_warehouse_pipeline'))").fetchone()[
            0
        ]:
            raise RuntimeError("Another pipeline run is active")
        initialize(lock)
        lock.commit()
        lock.execute(
            "insert into ops.pipeline_runs(run_id,batch_id,status,stage) values(%s,%s,'running',%s)",
            (run_id, args.batch_id, stage),
        )
        lock.commit()
        try:
            stages = ["ingest", "load", "build", "export"]
            stages += ["train"] if args.dataset == "train" else []
            stages += ["score", "report"]
            if args.dataset == "test" and not args.model_version:
                raise ValueError("Scoring unlabeled test data requires --model-version")
            result = {}
            for stage in stages:
                lock.execute("update ops.pipeline_runs set stage=%s where run_id=%s", (stage, run_id))
                lock.commit()
                LOG.info("stage=%s batch=%s", stage, args.batch_id)
                if stage == "ingest":
                    ingest(args.batch_id, args.dataset, args.sample_size, args.seed, args.start, args.end)
                elif stage == "load":
                    load(args.batch_id)
                elif stage == "build":
                    transform.build(args.batch_id, args.feature_version, args.force, args.docs)
                elif stage == "export":
                    result["export_dir"] = str(transform.export(args.batch_id, args.feature_version))
                elif stage == "train":
                    result["model_version"] = modeling.train(
                        Path(result["export_dir"]), args.model_version, args.gap_weeks
                    ).name
                elif stage == "score":
                    result["model_version"] = result.get("model_version", args.model_version)
                    result["scores"] = str(
                        modeling.score(Path(result["export_dir"]), result["model_version"])
                    )
                else:
                    from .reporting import report

                    report(args.batch_id, result["model_version"])
            result.update(run_id=run_id, batch_id=args.batch_id, status="success")
            lock.execute(
                "update ops.pipeline_runs set status='success',stage='complete',finished_at=now() "
                "where run_id=%s",
                (run_id,),
            )
            lock.commit()
            write_json(OUTPUT_DIR / f"runs/{run_id}.json", result)
            write_json(OUTPUT_DIR / "latest_run.json", result)
            print(json.dumps(result, indent=2))
        except BaseException as exc:
            lock.rollback()
            lock.execute(
                "update ops.pipeline_runs set status='failed',stage=%s,finished_at=now(),error=%s "
                "where run_id=%s",
                (stage, str(exc), run_id),
            )
            lock.commit()
            raise


def parser():
    config = settings()
    root = argparse.ArgumentParser(
        description="Credit warehouse: immutable ingest → dbt → temporal model → scoring"
    )
    sub = root.add_subparsers(dest="command", required=True)
    for name in ["ingest", "load", "build", "quality", "export", "run", "report"]:
        p = sub.add_parser(name)
        p.add_argument("--batch-id", required=name != "build", default="")
        if name in {"ingest", "run"}:
            p.add_argument("--dataset", choices=config["ingestion"]["datasets"], default="train")
            p.add_argument("--sample-size", type=int, default=None)
            p.add_argument("--seed", type=int, default=None)
            p.add_argument("--start", help="Inclusive date, YYYY-MM-DD")
            p.add_argument("--end", help="Inclusive date, YYYY-MM-DD")
        if name in {"build", "quality", "export", "run"}:
            p.add_argument("--feature-version", default=config["features"]["version"])
        if name in {"build", "run"}:
            p.add_argument(
                "--force",
                action="store_true",
                help="Recompute requested snapshots, preserving feature versions",
            )
            p.add_argument("--docs", action="store_true")
        if name in {"run", "report"}:
            p.add_argument("--model-version", required=name == "report")
        if name == "run":
            p.add_argument("--gap-weeks", type=int, default=None)
    for name in ["train", "score"]:
        p = sub.add_parser(name)
        p.add_argument("--export-dir", type=Path, required=True)
        p.add_argument("--model-version", required=name == "score")
        if name == "train":
            p.add_argument("--gap-weeks", type=int, default=None)
        else:
            p.add_argument("--out-of-time-only", action="store_true")
    sub.add_parser("config", help="Show resolved project configuration (no credentials)")
    return root


def main():
    os.umask(int(settings()["io"]["umask"], 8))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parser().parse_args()
    if args.command == "run":
        run_pipeline(args)
    elif args.command == "ingest":
        print(ingest(args.batch_id, args.dataset, args.sample_size, args.seed, args.start, args.end))
    elif args.command == "load":
        load(args.batch_id)
    elif args.command == "build":
        transform.build(args.batch_id, args.feature_version, args.force, args.docs)
    elif args.command == "quality":
        print(json.dumps(transform.quality(args.batch_id, args.feature_version), indent=2))
    elif args.command == "export":
        print(transform.export(args.batch_id, args.feature_version))
    elif args.command == "train":
        print(modeling.train(args.export_dir, args.model_version, args.gap_weeks))
    elif args.command == "score":
        print(modeling.score(args.export_dir, args.model_version, args.out_of_time_only))
    elif args.command == "report":
        from .reporting import report

        print(report(args.batch_id, args.model_version))
    else:
        print(json.dumps(settings(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
