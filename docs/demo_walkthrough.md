# Chạy và kiểm chứng pipeline

Các lệnh dưới đây chạy từ thư mục gốc trong PowerShell với Docker Compose v2. Nếu chưa có CSV, chạy [bộ kiểm thử độc lập](../README.md#run-the-tests-without-kaggle). Bộ này tự tạo 240 hồ sơ và kiểm tra luồng xử lý trong môi trường tạm.

## 1. Chuẩn bị dữ liệu

Đặt đủ năm nhóm file theo [sơ đồ dữ liệu](../data/README.md). Chỉ cần thư mục `train` để tái tạo báo cáo. Khởi tạo môi trường một lần với Python 3.11.

```powershell
python scripts/init_env.py
docker compose --profile airflow config --quiet
docker compose build pipeline
docker compose up -d postgres
docker compose run --rm pipeline config
```

Mật khẩu chỉ nằm trong `.env` cục bộ. Lệnh khởi tạo giữ nguyên file đã có. Khi nâng cấp, xem [các biến cần cập nhật cho v3](runbook.md). Mặc định lấy 30.000 hồ sơ theo tỷ trọng từng tuần với seed 42. Kiểm tra `SAMPLE_SIZE`, `SAMPLE_SEED` và `FEATURE_VERSION` trước khi chạy. Mỗi phiên bản feature phải khớp định nghĩa đã đăng ký.

## 2. Chạy một batch

```powershell
docker compose run --rm pipeline run --batch-id development-train --dataset train --model-version baseline-v3 --docs
docker compose up -d dashboard
```

Mở [dashboard](http://localhost:8501). Xem số hồ sơ, số feature và phân bố tỷ lệ default theo tuần. Ở biểu đồ nhóm điểm, nhóm 1 có xác suất default dự báo thấp nhất. Các ngưỡng phân nhóm được xác định trên tập train.

<details>
<summary>Các lệnh tương ứng nếu muốn chạy từng bước</summary>

```powershell
docker compose run --rm pipeline ingest --batch-id development-train --dataset train
docker compose run --rm pipeline load --batch-id development-train
docker compose run --rm pipeline build --batch-id development-train --docs
docker compose run --rm pipeline export --batch-id development-train
docker compose run --rm pipeline train --export-dir /app/outputs/features/development-train/v3 --model-version baseline-v3
docker compose run --rm pipeline score --export-dir /app/outputs/features/development-train/v3 --model-version baseline-v3
docker compose run --rm pipeline report --batch-id development-train --model-version baseline-v3
```

</details>

| Bước | Điểm cần kiểm tra |
|---|---|
| Ingest | `data/bronze/development-train/manifest.json` lưu hash và số dòng từng nguồn. Tất cả nhóm dùng chung tập hồ sơ. |
| Load | Đối chiếu ledger `ops.ingestion_batches` với manifest. Một lỗi khóa làm rollback cả lần nạp. |
| Build | dbt lọc lịch sử theo thời điểm xét duyệt và tổng hợp từng nhóm trước khi join. Xem kết quả ở `outputs/quality/development-train.json`. |
| Export | `outputs/features/development-train/v3/features.csv` chứa đầu vào đã đăng ký. Nhãn được tách riêng. |
| Train | Xem `outputs/models/baseline-v3/metrics.json`. So sánh validation và holdout theo tuần, có khoảng cách hai tuần giữa các tập. |
| Score và report | `gold.application_scores` lưu phiên bản model. Dashboard lấy số liệu tổng hợp trong `outputs/reports`. |

## 3. Lần theo một hồ sơ bằng SQL

Sau khi chạy batch train thành công, dùng `psql` trong container. File truy vấn tự chọn một hồ sơ có cả lịch sử đơn vay và bureau. Chỉ xem kết quả chi tiết trên máy.

```powershell
Get-Content -Raw docs/demo_queries.sql | docker compose exec -T postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'
```

- Truy vấn 2 và 3 kiểm tra số dòng và số hồ sơ duy nhất trong mỗi phiên bản. Kết quả khóa trùng phải rỗng.
- Truy vấn 8 và 9 tính lại số lượng và tổng tiền đơn vay trước để đối chiếu Gold. Nếu join trực tiếp nhiều nguồn con, một đơn có thể bị cộng nhiều lần.
- Truy vấn 10a so sánh hai cách ghép ngày bắt đầu. Truy vấn 10b đếm lý do loại ở Silver. Truy vấn 10c phải trả về 0 sai lệch giữa lịch sử hợp lệ và Gold.
- Truy vấn 12 phải trả về 0 dòng khi tìm `target` trong bảng feature. Truy vấn 13 đối chiếu phiên bản score với snapshot đang xem.

## 4. Chạy lại và so sánh

```powershell
$file = 'outputs/features/development-train/v3/features.csv'
$before = (Get-FileHash $file -Algorithm SHA256).Hash
docker compose run --rm pipeline run --batch-id development-train --dataset train --model-version baseline-v3
if ($LASTEXITCODE -ne 0) { throw 'Pipeline failed' }
$before -eq (Get-FileHash $file -Algorithm SHA256).Hash
```

Kết quả mong đợi là `True`. Cùng batch và cùng dữ liệu phải cho cùng nội dung file. Lệnh vẫn đọc nguồn để kiểm tra checksum. Khi đổi nguồn hoặc tập hồ sơ, tạo batch mới. Khi thay đổi định nghĩa feature hoặc huấn luyện model khác, cấp phiên bản mới tương ứng.

## 5. Scoring không nhãn và Airflow

Nếu có đủ nhóm file `test`, chạy sau khi đã huấn luyện xong. Lệnh dùng lại model đã lưu và không tính AUC trên dữ liệu thiếu nhãn.

```powershell
docker compose run --rm pipeline run --batch-id development-test --dataset test --model-version baseline-v3
```

Để xem hai DAG, chạy các lệnh sau rồi mở [Airflow](http://localhost:8080). Đăng nhập bằng `AIRFLOW_ADMIN_USER` và `AIRFLOW_ADMIN_PASSWORD` trong `.env`.

```powershell
docker compose --profile airflow build airflow-init
docker compose --profile airflow up -d airflow-webserver airflow-scheduler
docker compose --profile airflow exec airflow-scheduler airflow dags list-import-errors
```

`credit_train_baseline` nhận cohort đã nạp. `credit_batch_replay` dùng model đã có và logical date trong dữ liệu lịch sử. Các DAG khởi động ở trạng thái tạm dừng. Xem [runbook](runbook.md) để replay, backfill và khắc phục lỗi.

Dừng bằng `docker compose --profile airflow down` để giữ volume PostgreSQL. Xem [kiến trúc](architecture.md) và [kết quả đã ghi nhận](RESULTS.md) khi đối chiếu.
