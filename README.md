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
- See **Data limitations** below for what the data cannot show.

## Orchestration choice

Step Functions with EventBridge Scheduler was chosen over a Glue Workflow because the pipeline needs more than running Glue jobs in order:

| Need | Glue Workflow | Step Functions + EventBridge Scheduler |
|---|---|---|
| Run the 3 Glue jobs in order | Yes | Yes |
| Athena data check after the metrics job | Needs an extra Glue job | Built-in Athena step |
| Failure email | Needs a separate EventBridge rule | Built-in SNS step on failure |
| Retries with wait times | Job-level retries only | Per step, with increasing waits |
| Per-run settings (`days_back`) | Run properties, read through the Glue API | Passed as job arguments |
| Schedule in Eastern time | UTC cron (shifts with daylight saving time) | `America/New_York` time zone |

Trade-offs: two more services and IAM roles to manage, and a JSON definition to maintain (kept in this repo and deployed by CI/CD). A Glue Workflow would be simpler if the pipeline only ran Glue jobs.

## Failure handling and retries

| Layer | What happens |
|---|---|
| **Data checks inside each job** | The job fails on purpose if a check does not hold: S3 row counts differ from SQL Server (ingest), more than 5% of rows rejected or duplicate keys (clean), revenue totals differ between layers (clean and metrics). Bad data never reaches the dashboard. |
| **Rejected rows** | Removed rows are kept with a reason in `silver/rejected_items/` for review. |
| **Retries** | Step Functions retries each Glue step twice (after 1 minute, then 2 minutes) and the Athena check twice. Glue's own retry setting is 0, so retries happen in one place. |
| **Timeouts** | Glue jobs stop after 15 minutes (ingest, clean) or 30 minutes (metrics), so a stuck run cannot run up cost. |
| **Alerting** | If a step still fails, the run catches the error, emails it through SNS (`globalpartners-alerts`), and stops. Later steps do not run on bad input. |
| **Recovery** | Every job replaces its output instead of appending, so the pipeline can be rerun from the start. `days_back` = 3 rebuilds recent days; `days_back` = 0 rebuilds all history. |
| **Troubleshooting** | Step Functions shows each step's input, output and error. Glue job logs are in CloudWatch. |

## Data limitations

**Revenue and pricing**
- `item_price` is treated as the **line total**: it already includes quantity and option charges. The data dictionary calls it a unit price, but the data shows otherwise: for about 42,600 single-quantity items with paid options, about 92% match base price plus options. Using the documented formula would roughly add quantity and options twice (about $10.0M instead of $1.77M). This should be confirmed with the SME and the source system owner.
- **No discounts exist.** No `option_price` is negative, so metric 7 shows zero discounted orders.
- **No cost data,** so profit and margin cannot be calculated.
- All amounts are USD. 156 order lines have a price of $0 and are kept.

**Customers**
- **Guest orders:** orders with no `user_id` count in sales and location metrics but not in customer metrics. That is $163,954.01, about 9.3% of revenue.
- **History starts on 2020-04-21.** Customers who ordered before then have lower CLV than their true lifetime value.
- **CLV is historical** (actual spend to date), not a prediction of future spend.
- **Many one-time customers:** about half of customers ordered once, and 88% had not ordered in more than 45 days at the end of the data. Churn numbers reflect this.
- **No customer attributes** (age, location, sign-up date), so segments use purchase behavior only.

**Loyalty**
- `is_loyalty` is set per order, not per customer. 2,780 customers have both loyalty and non-loyalty orders. A member is defined as a customer with at least one loyalty order (5,745 customers).
- The member vs. non-member comparison shows a difference, not a cause: frequent customers may be more likely to join.

**Locations and time**
- 27 locations after removing the test app. The data has **no location names, addresses or time zones**; the dashboard shows the last 6 characters of the restaurant ID.
- All times are converted from UTC to **US Eastern**. If some locations are in other time zones, their dates and hours near midnight may be off by a few hours.
- Customer retention by location was not built.

**Source data quality** (handled in the clean job)
- 826 rows from the test app `Alltown Fresh - DEVELOPMENT` were removed.
- 1 row has no `lineitem_id` and was removed. 1 row has no category and is labeled "Unknown".
- 12 item names contain line breaks; they are replaced with spaces.
- `order_item_options` has 2,299 exact duplicate rows and 28 rows with no matching item. Options are used only to find discounts, so this does not affect revenue.
- `date_dim` covered only 2023. The calendar was extended to 2020-2024, with holidays calculated by the same rules (checked against 2023).

**Thresholds chosen for this project** (not given in the requirements)
- CLV tiers: top 20% High, middle 60% Medium, bottom 20% Low.
- Churn: Active 0-45 days since last order, At risk 46-180, Lapsed over 180.
- RFM: 12-month window; VIP = recent, 5+ orders and $75+; New = recent, 1-2 orders; Churn Risk = not recent, 0-2 orders.

**Pipeline and freshness**
- The source data ends on 2024-02-20, so the daily schedule is created disabled and results do not change from day to day.
- Ingest copies the full tables each run. SQL Server Express on RDS does not support change data capture, so incremental loading would need a timestamp-based approach.
- Order counts by category double count orders that span categories (about 25%); order counts come from `location_daily`.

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
