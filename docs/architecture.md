# Kiến trúc và hợp đồng dữ liệu

```mermaid
flowchart TD
  A[Raw CSV: read only] --> B[Python: deterministic cohort + chunked ingestion]
  B --> C[Bronze CSV + source hashes + immutable manifest]
  C --> D[Transactional COPY: PostgreSQL bronze]
  D --> E[dbt Silver: typed snapshot views]
  E --> F[Scope: selected batch or latest loaded case snapshot]
  F --> G[Aggregate person by case]
  F --> H[Filter event / availability, aggregate previous applications]
  F --> I[Normalize active/closed slots, temporal filter, aggregate bureau]
  G --> J[Gold: 30 features, no label]
  H --> J
  I --> J
  J --> K[CSV export + checksums]
  E --> L[Separate labels]
  K --> M[Train-only preprocessing + temporal LR baseline]
  L --> M
  M --> N[Frozen model + version registry]
  K --> O[Batch scores: feature hash + model version]
  N --> O
  O --> P[Reporting marts + dashboard]
```

## Grain và khóa

| Tầng / bảng | Một dòng đại diện cho | Khóa |
|---|---|---|
| `ops.ingestion_batches` | Một snapshot cohort được nạp thành công, bất biến | `batch_id` |
| `ops.batch_cases` | Một hồ sơ thuộc batch | `batch_id, dataset, case_id` |
| `bronze.base`, `bronze.static` | Một hồ sơ trong snapshot batch | `batch_id, dataset, case_id` |
| `bronze.person`, `bronze.previous`, `bronze.bureau` | Một bản ghi depth 1 của hồ sơ trong snapshot | `batch_id, dataset, case_id, num_group1` |
| `silver.stg_bureau` | Một slot active hoặc closed từ dòng bureau A | Khóa nguồn + `contract_kind` |
| `gold.mart_application_features` | Một hồ sơ với một định nghĩa feature, snapshot được chọn gần nhất | `dataset, case_id, feature_version` |
| `gold.application_scores` | Kết quả model cho hồ sơ và phiên bản feature | `dataset, case_id, feature_version, model_version` |

Không có bằng chứng `num_group1` là ID hợp đồng kinh tế tồn tại qua các snapshot. Vì vậy bureau count được diễn giải là **slot quan sát được**, không khẳng định số hợp đồng toàn hệ thống. Hai bộ cột active/closed là hai slot độc lập, không `COALESCE` ngày hoặc cộng tổng cấp khách hàng lặp lại trên từng dòng. `outstandingamount_362A` ưu tiên hơn fallback `debtoutstand_525A`; không cộng hai trường này với nhau.

PK của Bronze kiểm tra trùng ngay cả khi nằm ở hai file part khác nhau. Orphan được kiểm tra trước commit. Tất cả 5 nhóm và ledger cùng một transaction: lỗi ở nhóm cuối cũng không để lại batch nửa chừng. Một batch là **snapshot đầy đủ của từng case được chọn**; khi case có snapshot mới mà không còn child rows, feature lịch sử của case đó được tính lại về count 0, thay vì giữ dữ liệu cũ.

## Join và null

Person, previous và bureau được `GROUP BY batch_id, dataset, case_id` trước khi `LEFT JOIN` vào scope. Không join chéo các hàng lịch sử. Test kiểm tra grain Gold và số hồ sơ kỳ vọng, bên cạnh fixture xác nhận tổng dư nợ không bị nhân.

Count 0 có nghĩa không quan sát được bản ghi đủ điều kiện. Tổng tiền / trung bình / recency giữ null khi không có quan sát hợp lệ; không biến thiếu dữ liệu thành giá trị tiền 0. Thu nhập <= 0 không dùng làm mẫu số; tỷ lệ thành null. Người vay chính có `num_group1` bằng `features.applicant_group_id` trong `config/project.yml`. Giá trị mặc định của Home Credit là `0`. Tuổi ngoài khoảng cấu hình và employment start tương lai thành null. Imputation chỉ diễn ra trong model đã fit train, không sửa feature mart bằng thống kê toàn bộ dataset.

## Thời gian và chống leakage

- Scope dùng `date_decision` của chính hồ sơ, không dùng thời điểm chạy pipeline để tính recency.
- Đơn trước cần `creationdate_885D` không null và <= quyết định.
- Từ v2, bureau yêu cầu `start ≤ update ≤ decision` với active và `start ≤ close ≤ update ≤ decision` với closed. Mốc bắt buộc bị thiếu, thứ tự bất thường hoặc availability đến muộn đều khiến slot bị loại. Silver giữ `exclusion_reason` đầu tiên để kiểm toán. Quy định cần ngày đóng cho closed và loại ngày đóng sau cập nhật là lựa chọn bảo thủ của dự án.
- Cột bổ sung tùy chọn `source_available_at` là timestamp có timezone trong Bronze. Nếu có, phải <= cutoff quyết định; timestamp không bị cắt mất phần giờ. Cutoff mặc định là đầu ngày quyết định theo `cutoff_timezone` vì nguồn chỉ cung cấp ngày.
- Từ v3, Gold đánh dấu `availability_assumed` theo từng hồ sơ. Cờ bật khi thiếu mốc sẵn có ở chính hồ sơ hoặc ở bất kỳ dòng nào góp vào feature. Với nguồn một–nhiều, `bool_or` chạy sau bộ lọc thời gian. Lịch sử không tồn tại và dòng đã bị loại đều không bật cờ. Nếu chính hồ sơ đến sau cutoff, dbt chặn batch.
- Dashboard đếm hồ sơ có cờ trong batch. `Timestamped` nghĩa là các mốc đều có dữ liệu, `Assumed` nghĩa là mọi hồ sơ đều cần ít nhất một giả định, `Mixed` nghĩa là có cả hai nhóm. Cờ không chứng minh độ tin cậy của timestamp hay thời điểm nhãn trưởng thành. `lastupdate` chỉ là mốc sự kiện hoặc cập nhật.
- Feature tĩnh và các tổng DPD nội bộ là snapshot nguồn cung cấp; không có chuỗi lịch sử để tự chứng minh từng thành phần đã được biết tại quyết định.
- `target` chỉ có trong `silver.stg_labels` và `labels.csv`; predictor là allowlist. ID, tuần và ngày chỉ làm metadata/split, không vào estimator.

Đây là **temporal validation có giới hạn**, không phải chứng nhận PIT đầy đủ hay mô phỏng hệ thống online chính xác. Nhãn không có thời điểm trưởng thành; gap 2 tuần mặc định không chứng minh mọi nhãn train đã có trước validation. `case_id` là hồ sơ, không là customer ID; chưa chứng minh các khách hàng độc lập giữa các split.

### Cách kiểm tra ánh xạ bureau A

| Nhóm | Ngày bắt đầu | Cập nhật | Đóng thực tế |
|---|---|---|---|
| Active | `dateofcredstart_739D` | `lastupdate_1112D` | Không áp dụng |
| Closed | `dateofcredstart_181D` | `lastupdate_388D` | `dateofrealrepmt_138D` |

Đây là suy luận từ dữ liệu. Đính chính của Kaggle xác nhận 181D là ngày bắt đầu nhưng chưa xác nhận nhóm của cả hai cột. Trên cùng cohort phát triển, ghép 739D với ngày đóng có 30.213 / 35.644 cặp bị đảo. Khi ghép 181D với ngày đóng còn 113 / 132.535 cặp bị đảo. Cả 52.096 dòng có 739D đều có ngày cập nhật 1112D. Trong 133.266 dòng có 181D, có 133.263 dòng có ngày cập nhật 388D. Kiểm tra độc lập với nhãn và điểm model. Khi chuyển mapping, một dòng có thể tạo số slot khác trước nên phải so sánh cả số hồ sơ được bao phủ. Xem truy vấn 10a–10c trong `docs/demo_queries.sql`.

## Incremental, version và tái tạo

`int_application_scope` chọn snapshot được nạp gần nhất cho từng case, hoặc snapshot chính xác khi truyền `batch_id`. Chỉ case có batch khác Gold hoặc phiên bản feature mới được tính lại. dbt `delete+insert` thay đúng composite key, trong transaction của model. Chạy lại batch đã dùng có scope rỗng; feature hash và computed time được giữ nguyên. `--force` tính lại có chủ đích; dữ liệu export loại computed time nên vẫn so sánh checksum được.

Định nghĩa feature gồm SQL, source mapping, dictionary và tham số feature được hash trong registry. Cùng tên version với định nghĩa khác bị chặn. Model identity gồm checksum input feature/label, dictionary, implementation và config. Artifact model có checksum; scoring kiểm tra lại schema và version.

Gold lưu một snapshot được chọn cho mỗi version; không phải SCD2 của mọi thay đổi. Bronze giữ toàn bộ snapshot để backfill chính xác bằng `build --batch-id <old>`. Thao tác này thay trạng thái Gold của các case trong batch cũ; dùng export đã đóng băng hoặc môi trường riêng nếu cần phân tích nhiều snapshot đồng thời. `computed_at`, `loaded_at`, run ID là metadata vận hành nên có thể khác khi dựng môi trường mới; giá trị feature/export phải nhất quán.

Local advisory locks chặn nạp, build, score trùng thời điểm. Airflow giới hạn một run/DAG, retry hai lần. `credit run` có audit thành công/thất bại từng stage. Task Airflow có log/trạng thái riêng trong metadata DB; chúng gọi cùng CLI, không có phiên bản logic thứ hai.

## Nguồn tham khảo

- [Home Credit dataset và đính chính `dateofcredstart_181D`](https://www.kaggle.com/competitions/home-credit-credit-risk-model-stability/data)
- [Mô tả các cặp cột bureau A](https://bartvanwoesik.github.io/home_credit/train_credit_bureau_a_1_0/) — một số mô tả cũ mâu thuẫn; ưu tiên đính chính của Kaggle cho start date.
- [Feast: point-in-time joins và availability](https://docs.feast.dev/getting-started/concepts/point-in-time-joins)
- [dbt incremental models](https://docs.getdbt.com/docs/build/incremental-models)
- [Airflow 2.10.5 Python operators](https://airflow.apache.org/docs/apache-airflow/2.10.5/howto/operator/python.html)
