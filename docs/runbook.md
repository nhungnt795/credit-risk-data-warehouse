# Vận hành và tái tạo

## Cấu hình môi trường

Chạy `python scripts/init_env.py` ở thư mục gốc để tạo `.env` với mật khẩu ngẫu nhiên. Lệnh giữ nguyên file đã có. Docker Compose lấy thông tin kết nối dbt và hai URL từ cấu hình PostgreSQL. Chỉ dùng file này trên máy cá nhân. Xem [hướng dẫn chuẩn bị CSV](../data/README.md) và [các bước chạy](demo_walkthrough.md).

Trong Docker, Python và dbt cùng truy cập host `postgres` qua cổng nội bộ. Nếu chạy Python trực tiếp trên máy, cài Python 3.11 cùng `requirements.lock`, đặt các biến môi trường cho cả hai kết nối theo host và cổng đã công bố.

Đường dẫn mặc định được giải từ project root, không chứa username hoặc ổ đĩa. Có thể override `PROJECT_ROOT`, `CONFIG_DIR`, `RAW_DATA_DIR`, `BRONZE_DIR`, `OUTPUT_DIR`. Nếu đổi output path trong container, cập nhật volume mount tương ứng. Không đổi password của PostgreSQL đã có volume rồi mong database tự đổi; đổi password qua SQL hoặc cấu hình đúng credential đang có.

## Nâng cấp lên v3

Nếu đã có `.env`, giữ nguyên các mật khẩu và bổ sung hoặc cập nhật những dòng dưới đây. Người cài mới nhận các biến này từ `.env.example` qua lệnh khởi tạo.

```dotenv
FEATURE_VERSION=v3
MODEL_VERSION=baseline-v3
PIPELINE_RETRIES=2
PIPELINE_MAX_ACTIVE_RUNS=1
```

Chạy lại batch huấn luyện ở phần tiếp theo trước khi dùng model mới trong Airflow. Lệnh này giữ nguyên Gold và model cũ, tái sử dụng Bronze nếu nguồn và lựa chọn hồ sơ trùng khớp. Không cần xóa volume hoặc full refresh. Nếu dùng Airflow, chạy lại `docker compose --profile airflow up -d airflow-webserver airflow-scheduler` để áp dụng biến mới.

### Điểm cấu hình

| Nơi chỉnh | Tác dụng |
|---|---|
| `config/sources.yml` | Mỗi nhóm ánh xạ tên chuẩn sang tên cột trong CSV. Nếu nguồn đặt tên mốc sẵn có khác, thêm `availability_column` cùng cấp với `columns`. Khi đã khai báo, cột này bắt buộc tồn tại. Mặc định, pipeline đọc `source_available_at` khi có. |
| `config/project.yml` → `features.applicant_group_id` | Chọn người vay chính theo `num_group1` để tính thu nhập, tuổi và thâm niên. `person_count` vẫn đếm mọi người đủ điều kiện. |
| `config/project.yml` → `dashboard` | `recent_runs` giới hạn số lần chạy truy vấn từ PostgreSQL. `coefficient_limit` giới hạn số hệ số trên dashboard. |
| `.env` | `PIPELINE_RETRIES`, `PIPELINE_RETRY_SECONDS` và `PIPELINE_MAX_ACTIVE_RUNS` điều khiển retry và số lần chạy đồng thời của mỗi DAG. Khóa trong PostgreSQL vẫn bảo vệ bước build. |
| `.env` (tùy chọn) | `DBT_THREADS` và `DBT_CONNECT_TIMEOUT` thay đổi số luồng và thời gian chờ kết nối dbt theo giây. |

Thay đổi mapping nguồn cần batch mới. Manifest mới lưu checksum của mapping và từ chối dùng lại batch nếu mapping thay đổi. Manifest định dạng 1 có từ trước v3 chưa lưu checksum này. Giữ đúng mapping gốc khi dùng các batch cũ. Thay đổi định nghĩa feature cần cả phiên bản feature và model mới. Thay đổi giới hạn hiển thị chỉ cần chạy lại `report`.

## Incremental và rerun

```powershell
docker compose run --rm pipeline run --batch-id development-train --dataset train --model-version baseline-v3
```

Chạy lại đúng lệnh để kiểm tra idempotency: raw được đối chiếu SHA-256; ingest/load là no-op nếu batch bất biến, dbt bỏ qua case không đổi, model cũ được kiểm tra signature và tái dùng, upsert score không sửa `scored_at` nếu input không đổi. Hash `features.csv` trước và sau phải giống nhau. Việc kiểm tra raw checksum vẫn đọc lại các file lớn — idempotency không đồng nghĩa không có I/O.

Muốn thay dữ liệu/cohort dùng **batch ID mới**. Batch đã activate không được ghi đè. Dùng snapshot đầy đủ từng case, bao gồm việc không còn child record, để correction/deletion có nghĩa rõ ràng. Source file gốc vẫn được giữ tại raw, manifest lưu tên/hash/kích thước và số dòng được chọn từng part.

## Backfill một khoảng ngày

```powershell
docker compose run --rm pipeline ingest --batch-id backfill-example --dataset train --start 2020-06-01 --end 2020-06-07
docker compose run --rm pipeline load --batch-id backfill-example
docker compose run --rm pipeline build --batch-id backfill-example
docker compose run --rm pipeline export --batch-id backfill-example
docker compose run --rm pipeline score --export-dir /app/outputs/features/backfill-example/v3 --model-version baseline-v3 --out-of-time-only
```

Ngày là ví dụ; chọn khoảng có trong raw và sau train cutoff của model. Không retrain chỉ để score lại. Có thể `build --batch-id <batch-cũ> --force` rồi export để tái tạo snapshot lịch sử. Version logic cũ cần checkout đúng source/config đã đăng ký; registry chặn dùng code mới với tên feature cũ.

Không dùng `dbt --full-refresh` cho vận hành thường ngày vì sẽ dựng lại bảng và mất các feature version cũ trong Gold. Dùng feature version mới hoặc `--force` theo batch. Python ingestion hiện quét lại các part khi tạo batch mới; PostgreSQL/dbt chỉ tính case cần thay đổi. Với dataset lớn và nhiều ngày replay, đây là trade-off rõ ràng: có thể bổ sung index/partition raw Parquet để giảm I/O, nhưng không gọi đây là CDC thật.

## Replay Airflow

DAG mặc định paused và không tự chạy theo ngày hiện tại. Sau khi đã train model:

```powershell
docker compose --profile airflow up -d airflow-webserver airflow-scheduler
docker compose --profile airflow exec airflow-scheduler airflow dags list-import-errors
docker compose --profile airflow exec airflow-scheduler airflow dags test credit_batch_replay 2020-06-01 --conf '{"model_version":"baseline-v3","dataset":"train"}'
```

Lệnh `dags test` chạy toàn bộ DAG cho logical date chỉ định và lưu task logs. Để scheduler xử lý, unpause DAG và trigger qua UI với logical date lịch sử. `REPLAY_SCHEDULE` có thể là cron; khi đổi phải restart scheduler. Không trỏ một schedule ngày hiện tại vào static dataset 2019–2020 rồi kỳ vọng có dữ liệu mới. Với backfill nhiều ngày, trigger từng ngày bằng UI hoặc `airflow dags backfill` theo khoảng, model đóng băng; kiểm tra train cutoff trước.

Training DAG cần cohort đã ingest/load, params bắt buộc `batch_id`, `model_version`. Thứ tự ingest → load → build/tests → export → score nằm trong DAG replay; quy trình train là riêng để tránh vô tình dùng label tương lai khi daily scoring.

`workspace-init` chuẩn bị quyền ghi theo group chung cho Bronze/output/dbt artifacts. CLI dùng umask từ `config/project.yml`; Airflow vẫn chạy bằng user không phải root. Không đổi quyền raw hoặc source code. Nếu restore artifact từ ngoài vào khiến Airflow không ghi được, chạy `docker compose run --rm workspace-init` rồi retry task.

Các task gọi process độc lập trong Python venv riêng, không mount Docker socket. Airflow metadata và credit warehouse dùng hai DB riêng trên cùng PostgreSQL local.

## Chạy tests trên database tách biệt

```powershell
docker compose -f compose.test.yaml up --build --abort-on-container-exit --exit-code-from test
docker compose -f compose.test.yaml down
```

Compose tạo một mạng nội bộ và PostgreSQL tạm trong bộ nhớ, không gắn thư mục dữ liệu trên máy. Không cần file `.env` hoặc CSV thật. Bộ test tự tạo 240 hồ sơ trong 24 tuần, chạy dbt, kiểm tra dữ liệu đến muộn, bản ghi trùng và chạy lại batch. Integration test chỉ cho phép xóa schema trong DB có hậu tố `_test` hoặc `_ci`. Chỉ dùng môi trường thử nghiệm riêng.

## Sự cố thường gặp

| Triệu chứng | Cách xử lý |
|---|---|
| Thiếu source group / cột | Kiểm tra raw layout và `sources.yml`; tất cả part của 5 nhóm đều cần có |
| Duplicate key / orphan | Kiểm tra source grain, không tự `DISTINCT` số tiền; batch lỗi rollback toàn bộ |
| Batch ID immutable | Dùng batch ID mới khi raw/seed/sample/date thay đổi |
| Feature logic/config changed | Tăng `FEATURE_VERSION`; không dùng cùng tên cho định nghĩa mới |
| Model signature changed | Dùng model version mới; giữ artifact cũ để tái tạo |
| Null gate thất bại | Xem `outputs/quality/<batch>.json`, xác minh source coverage trước khi thay threshold |
| Một split chỉ có một lớp | Tăng cohort hoặc điều chỉnh split theo config; AUC không có nghĩa với một lớp |
| Out-of-time scoring bị chặn | Chọn ngày sau train cutoff hoặc dùng chế độ descriptive để kiểm tra plumbing, không gọi là backtest |
| Dashboard chưa có dữ liệu | Chạy thành công `run` hoặc `report`; server chỉ phục vụ thư mục reporting |
| Port đang dùng | Đổi cổng host trong `.env` rồi recreate service |
| DAG parse lỗi | Xem `list-import-errors`; xác minh các biến môi trường bắt buộc và rebuild Airflow |

## Dừng và phục hồi

`docker compose --profile airflow down` dừng services nhưng giữ named volumes và file artifacts. Không dùng `down -v` nếu muốn giữ DB. Để backup, dùng `pg_dump` database warehouse cùng thư mục Bronze/model/export/config và source revision. Sau restore, đối chiếu checksum manifest, feature definition registry và model registry trước khi scoring.
