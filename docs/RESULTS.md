# Kết quả thực nghiệm

Tạo tự động từ artifacts của lần chạy thành công trên CSV thật. Không phải metric từ fixture CI hoặc Kaggle leaderboard.

- Batch: `development-train`; feature: `v3`; model: `baseline-v3`.
- Cohort: 30,000 hồ sơ; 30 numeric features.
- dbt: 17 data tests PASS trong build được ghi nhận.

| Nhóm nguồn | Dòng trong cohort |
|---|---:|
| base | 30,000 |
| static | 30,000 |
| person | 58,563 |
| previous | 127,646 |
| bureau | 313,647 |

## Temporal baseline

| Split | Tuần | Hồ sơ | Default | AUC | KS | Brier |
|---|---|---:|---:|---:|---:|---:|
| train | 0–52 | 21,396 | 691 | 0.7621 | 0.3909 | 0.0302 |
| validation | 55–70 | 3,474 | 155 | 0.6992 | 0.3134 | 0.0429 |
| holdout | 73–91 | 3,996 | 83 | 0.7816 | 0.4683 | 0.0201 |

Gap: 2 tuần. Các hồ sơ trong gap không được dùng để fit/đánh giá. Train là in-sample; validation và holdout là out-of-time. Không fit lại trên holdout.

## Chất lượng và bộ lọc thời gian

- Gold: 30,000 / expected 30,000; null gate PASS.
- Hồ sơ có ít nhất một mốc sẵn có phải giả định: 30,000.
- Cảnh báo null cao: không có theo ngưỡng cấu hình.

| Nguồn lịch sử | Quan sát | Đủ điều kiện | Bị loại | Availability thiếu |
|---|---:|---:|---:|---:|
| previous | 127,646 | 124,937 | 2,709 | 127,646 |
| bureau | 187,749 | 147,416 | 40,333 | 187,749 |

Có 23,691 / 30,000 hồ sơ có lịch sử bureau đủ điều kiện. Mỗi quan sát bị loại ở Silver được đếm một lần theo lỗi đầu tiên.

| Lý do loại | Số quan sát bureau |
|---|---:|
| `future_snapshot` | 35,020 |
| `missing_start` | 2,387 |
| `close_after_snapshot` | 1,013 |
| `missing_close` | 729 |
| `future_close` | 591 |
| `future_start` | 477 |
| `start_after_close` | 113 |
| `missing_snapshot` | 3 |

## Tái tạo

Feature CSV SHA-256: `9c28a981cab1cd9666f273d59e186d6c26399ba436c9f537b71c6632b4ee55a1`.

Model SHA-256: `0ccd8fadaf0040f0b6ac3249ce667e4e006e022c5bb1df62641a0fc6a90692fc`.

`docs/evidence.json` lưu aggregate bằng chứng. Artifacts đầy đủ trong `outputs/`, không commit raw/individual records. Khi đổi cohort, cấu hình hoặc code, chạy lại rồi tạo lại báo cáo này.

## Giới hạn

Snapshot availability và label maturity không có trong nguồn. Đây là baseline nghiên cứu trên cohort phát triển, chưa phải PIT đầy đủ hoặc model dùng phê duyệt tín dụng. Các tiền/DPD đã bị biến đổi; score chưa calibration. Xem [kiến trúc và giới hạn](architecture.md) để diễn giải kết quả.
