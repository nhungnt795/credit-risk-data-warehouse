# Home Credit CSV inputs

The [Home Credit competition data](https://www.kaggle.com/competitions/home-credit-credit-risk-model-stability/data) must be obtained directly from Kaggle. Sign in, follow the competition access terms and extract the CSV files locally. To run the automated suite without Kaggle access, use the [synthetic test setup](../README.md#run-the-tests-without-kaggle).

Put all matching parts of the five source groups under the same split. The asterisk below matches each numbered file part. Leave the original file names and column headers intact.

```text
data/raw/csv_files/
├── train/
│   ├── train_base.csv
│   ├── train_static_0_*.csv
│   ├── train_person_1.csv
│   ├── train_applprev_1_*.csv
│   └── train_credit_bureau_a_1_*.csv
└── test/                              # optional, for scoring without labels
    ├── test_base.csv
    ├── test_static_0_*.csv
    ├── test_person_1.csv
    ├── test_applprev_1_*.csv
    └── test_credit_bureau_a_1_*.csv
```

| Source | Meaning of one row | Key within a batch and split |
|---|---|---|
| Base | Application and decision date | `case_id` |
| Static | Application attributes | `case_id` |
| Person | Person associated with an application | `case_id, num_group1` |
| Previous | Previous application record | `case_id, num_group1` |
| Bureau A | Source record with possible active and closed observations | `case_id, num_group1` |

[Source contracts](../config/sources.yml) map each field from its warehouse name to the CSV header. If an upstream header changes, update the value on the right, including each group's own case key. To use an alternate availability timestamp, set `availability_column` beside `columns` for that group. See the [runbook](../docs/runbook.md) for versioning and migration. The loader selects cases from base once and filters every group to that cohort. A small sample still requires scanning the input parts. The test split can omit `target`.

Compose mounts `data/raw` read-only. The pipeline writes selected snapshots and manifests to `data/bronze/<batch_id>`. Keep both directories, model files, individual predictions and exports local.
