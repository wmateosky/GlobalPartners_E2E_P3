# GlobalPartners business insights pipeline (AWS)

Turns restaurant order data into 7 business metrics, with customer lifetime value (CLV) as the primary goal.

**Flow:** SQL Server on RDS → Glue (PySpark) → S3 raw → silver → gold → Athena → Streamlit on EC2
**Orchestration:** EventBridge Scheduler → Step Functions → Glue jobs → Athena check, with SNS email on failure
**CI/CD:** GitHub Actions tests every pull request and deploys every merge to `main`

Architecture diagram: `docs/GlobalPartners_Architecture.drawio` (open at app.diagrams.net).

## Folders

| Folder | Contents |
|---|---|
| `setup/` | `load_to_rds.py`: loads the 3 source CSVs into RDS SQL Server (run once, from CloudShell) |
| `glue/` | The 3 Glue PySpark jobs: `ingest_job.py`, `clean_job.py`, `metrics_job.py` |
| `sql/` | `athena_tables.sql`: Athena tables over the gold layer, plus check queries |
| `orchestration/` | `pipeline.asl.json` (Step Functions) and `setup_automation.sh` (SNS, schedule, IAM roles) |
| `dashboard/` | `dashboard.py` (Streamlit, 7 pages) and `deploy_dashboard.sh` (runs it on EC2) |
| `deploy/` | `deploy.py`: uploads scripts and updates the Glue jobs and state machine |
| `tests/` | End-to-end tests of the clean and metrics jobs on a small hand-checked sample |
| `.github/workflows/` | `ci_cd.yml`: test, then deploy |

## Data layers

| Layer | Tables | Built by |
|---|---|---|
| raw | `order_items`, `order_item_options`, `date_dim`: unchanged copies of SQL Server | `ingest_job.py` (full daily refresh) |
| silver | `order_items`, `orders`, `date_dim` (2020-2024), `rejected_items` | `clean_job.py` |
| gold | `customer_daily` (metrics 1, 2, 3, 5), `sales_daily` (4), `location_daily` (6, 7) | `metrics_job.py` |

## Business rules

- `item_price` is the line total: it already includes quantity and options, so neither is added again.
- Removed: test app orders (`Alltown Fresh - DEVELOPMENT`) and rows with no line item ID. They are kept in `silver/rejected_items/`.
- Dates use US Eastern time. Orders with no `user_id` count in sales but not in customer metrics.
- CLV tiers: top 20% High, middle 60% Medium, bottom 20% Low, recalculated each day.
- Churn status: Active (0-45 days since last order), At risk (46-180), Lapsed (over 180).
- RFM segments use the last 12 months: VIP, New, Churn Risk, Regular.
- Loyalty member: at least one loyalty order. Discount: a negative `option_price` (none exist in the source data).

## Failure recovery

- Each Glue step retries twice (1 minute, then 2 minutes). If it still fails, SNS emails an alert and the run stops.
- Every job replaces its output instead of appending, so any run can simply be rerun.
- Jobs fail on purpose when checks don't hold: row counts copied to S3, more than 5% of rows rejected, duplicate keys, revenue totals that don't match between layers.
- The daily run rebuilds the last 3 days (`days_back` = 3) to pick up late orders. A manual run with `{"days_back": "0"}` rebuilds all history.

## Setup order (first time)

1. S3 bucket `globalpartners-pipeline-dea` with `raw/`, `silver/`, `gold/`, `scripts/`, `athena-results/`
2. RDS SQL Server Express, then `python3 setup/load_to_rds.py` in CloudShell
3. Secrets Manager secret, Glue IAM role, VPC endpoints (S3 gateway, Secrets Manager), Glue JDBC connection
4. Glue jobs `globalpartners-ingest`, `globalpartners-clean`, `globalpartners-metrics` (Glue 6.0, G.1X, 2 workers)
5. Run `sql/athena_tables.sql` in Athena
6. In CloudShell: `bash orchestration/setup_automation.sh you@example.com owner/repo`
7. In GitHub, add the repository variable `AWS_DEPLOY_ROLE_ARN` (printed by step 6)
8. Dashboard: `bash dashboard/deploy_dashboard.sh YOUR_PC_IP` in CloudShell

## Tests

Requires Java 17 and Python 3.11+:

```
pip install -r requirements.txt
pytest -q
```

## Cost control

RDS, the Secrets Manager VPC endpoint and the EC2 dashboard bill while they exist or run. Stop RDS and EC2 and delete the endpoint when not in use. Glue and Athena bill only per run or query. The daily schedule is created disabled, because the source data ends on 2024-02-20 and RDS is normally stopped.
