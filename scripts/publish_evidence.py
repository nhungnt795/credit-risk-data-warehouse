"""Publish aggregate, measured portfolio evidence; never copy personal case records."""

from __future__ import annotations

import json

from credit_warehouse.settings import BRONZE_DIR, OUTPUT_DIR, ROOT, sha256, write_json


def main():
    run = json.loads((OUTPUT_DIR / "latest_run.json").read_text())
    batch, model = run["batch_id"], run["model_version"]
    manifest = json.loads((BRONZE_DIR / batch / "manifest.json").read_text())
    model_dir = OUTPUT_DIR / "models" / model
    metadata = json.loads((model_dir / "metadata.json").read_text())
    metrics = json.loads((model_dir / "metrics.json").read_text())
    quality = json.loads((OUTPUT_DIR / "quality" / f"{batch}.json").read_text())
    if batch != metadata["training_batch_id"] or quality["feature_version"] != metadata["feature_version"]:
        raise ValueError("Publish only a training batch and its matching model version")
    dbt = json.loads(
        (OUTPUT_DIR / "dbt" / batch / metadata["feature_version"] / "run_results.json").read_text()
    )
    tests = [r for r in dbt["results"] if r["unique_id"].startswith("test.")]
    if not tests or any(t["status"] != "pass" for t in tests):
        raise RuntimeError("Cannot publish evidence without a successful dbt build/tests")
    evidence = dict(
        batch=batch,
        model=model,
        feature_version=metadata["feature_version"],
        source_rows={k: v["rows"] for k, v in manifest["groups"].items()},
        metrics=metrics,
        split_ranges=metadata["split_ranges"],
        quality=quality,
        feature_export_sha256=sha256(
            OUTPUT_DIR / "features" / batch / metadata["feature_version"] / "features.csv"
        ),
        model_sha256=metadata["artifact_sha256"],
        dbt_test_count=len(tests),
        dbt_tests_passed=True,
    )
    docs = ROOT / "docs"
    write_json(docs / "evidence.json", evidence)
    lines = [
        "# Kết quả thực nghiệm",
        "",
        "Tạo tự động từ artifacts của lần chạy thành công trên CSV thật. "
        "Không phải metric từ fixture CI hoặc Kaggle leaderboard.",
        "",
        f"- Batch: `{batch}`; feature: `{metadata['feature_version']}`; model: `{model}`.",
        f"- Cohort: {manifest['selected_cases']:,} hồ sơ; {quality['feature_count']} numeric features.",
        f"- dbt: {len(tests)} data tests PASS trong build được ghi nhận.",
        "",
        "| Nhóm nguồn | Dòng trong cohort |",
        "|---|---:|",
    ]
    lines += [f"| {k} | {v['rows']:,} |" for k, v in manifest["groups"].items()]
    lines += [
        "",
        "## Temporal baseline",
        "",
        "| Split | Tuần | Hồ sơ | Default | AUC | KS | Brier |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for name, value in metrics.items():
        boundary = metadata["split_ranges"][name]
        lines.append(
            f"| {name} | {boundary['min_week']}–{boundary['max_week']} | {value['rows']:,} "
            f"| {value['defaults']:,} | {value['auc']:.4f} | {value['ks']:.4f} | {value['brier']:.4f} |"
        )
    lines += [
        "",
        f"Gap: {metadata['gap_weeks']} tuần. Các hồ sơ trong gap không được dùng để fit/đánh giá. "
        "Train là in-sample; validation và holdout là out-of-time. Không fit lại trên holdout.",
        "",
        "## Chất lượng và bộ lọc thời gian",
        "",
        f"- Gold: {quality['rows']:,} / expected {quality['expected_rows']:,}; null gate PASS.",
        f"- Hồ sơ có ít nhất một mốc sẵn có phải giả định: {quality['availability']['assumed_rows']:,}.",
        f"- Cảnh báo null cao: {', '.join(quality['warnings']) or 'không có theo ngưỡng cấu hình'}.",
        "",
        "| Nguồn lịch sử | Quan sát | Đủ điều kiện | Bị loại | Availability thiếu |",
        "|---|---:|---:|---:|---:|",
    ]
    lines += [
        f"| {name} | {v['observed_rows']:,} | {v['eligible_rows']:,} | {v['excluded_rows']:,} "
        f"| {v['unknown_availability_rows']:,} |"
        for name, v in quality["temporal_filters"].items()
    ]
    bureau = quality["temporal_filters"]["bureau"]
    if "exclusion_reasons" in bureau:
        lines += [
            "",
            f"Có {bureau['applications_with_history']:,} / {quality['rows']:,} hồ sơ có lịch sử bureau "
            "đủ điều kiện. Mỗi quan sát bị loại ở Silver được đếm một lần theo lỗi đầu tiên.",
            "",
            "| Lý do loại | Số quan sát bureau |",
            "|---|---:|",
        ]
        lines += [
            f"| `{reason}` | {count:,} |"
            for reason, count in sorted(bureau["exclusion_reasons"].items(), key=lambda item: -item[1])
        ]
    lines += [
        "",
        "## Tái tạo",
        "",
        f"Feature CSV SHA-256: `{evidence['feature_export_sha256']}`.",
        "",
        f"Model SHA-256: `{evidence['model_sha256']}`.",
        "",
        "`docs/evidence.json` lưu aggregate bằng chứng. Artifacts đầy đủ trong `outputs/`, không commit "
        "raw/individual records. Khi đổi cohort, cấu hình hoặc code, chạy lại rồi tạo lại báo cáo này.",
        "",
        "## Giới hạn",
        "",
        "Snapshot availability và label maturity không có trong nguồn. Đây là baseline nghiên cứu trên "
        "cohort phát triển, chưa phải PIT đầy đủ hoặc model dùng phê duyệt tín dụng. Các tiền/DPD đã bị "
        "biến đổi; score chưa calibration. Xem [kiến trúc và giới hạn](architecture.md) để diễn giải kết quả.",
        "",
    ]
    (docs / "RESULTS.md").write_text("\n".join(lines), encoding="utf-8")
    print(docs / "RESULTS.md")


if __name__ == "__main__":
    main()
