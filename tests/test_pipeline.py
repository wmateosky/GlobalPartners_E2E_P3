"""Runs the clean and metrics jobs end to end on a small, hand-checked sample.

  pytest -q
"""
import json
import pathlib
import subprocess
import sys
from datetime import datetime
from decimal import Decimal as D

import pandas as pd
import pytest
from pyspark.sql import SparkSession

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "glue"))
sys.path.insert(0, str(ROOT / "deploy"))

APP, TEST_APP = "Alltown Fresh", "Alltown Fresh - DEVELOPMENT"
# (app, restaurant, utc time, order, line, user, loyalty, category, name, price, qty)
ITEMS = [
    (APP, "R1", "2023-01-10 15:00:00", "O1", "L1", "U1", "TRUE", "Sandwiches", "Sub", "10.49", 1),
    (APP, "R1", "2023-01-10 15:00:00", "O1", "L2", "U1", "TRUE", "Drinks", "Line\nbreak", "2.00", 2),
    (APP, "R2", "2023-03-01 02:30:00", "O2", "L3", "U1", "FALSE", "Bowls", "Bowl", "12.00", 1),  # Feb 28 local
    (APP, "R2", "2023-02-01 18:00:00", "O3", "L4", "U2", "FALSE", "Bowls", "Bowl", "5.00", 1),
    (APP, "R1", "2023-02-02 18:00:00", "O4", "L5", "", "FALSE", "Salads", "Salad", "7.25", 1),   # guest
    (TEST_APP, "R9", "2023-02-02 18:00:00", "O5", "L6", "U3", "FALSE", "Test", "Test", "99.00", 1),
    (APP, "R1", "2023-02-02 18:00:00", "O6", "", "U2", "FALSE", "Salads", "Salad", "1.00", 1),   # no line id
]
OPTIONS = [("O1", "L1", "Add-ons", "Lettuce", "0.50", 1), ("O3", "L4", "Promo", "Coupon", "-1.00", 1)]


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    base = tmp_path_factory.mktemp("lake")
    spark = SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    items = spark.createDataFrame(
        [(a, r, datetime.fromisoformat(t + "+00:00"), o, l, u, y, c, n, D(p), q) for a, r, t, o, l, u, y, c, n, p, q in ITEMS],
        "app_name string, restaurant_id string, creation_time_utc timestamp, order_id string, lineitem_id string, "
        "user_id string, is_loyalty string, item_category string, item_name string, item_price decimal(10,2), "
        "item_quantity int")
    options = spark.createDataFrame([(o, l, g, n, D(p), q) for o, l, g, n, p, q in OPTIONS],
        "order_id string, lineitem_id string, option_group_name string, option_name string, "
        "option_price decimal(10,2), option_quantity int")
    dates = spark.createDataFrame([("01-01-2023", 2023, 1, 52, "Sunday", "TRUE", "TRUE", "New Year's Day")],
        "date_key string, year int, month int, week int, day_of_week string, is_weekend string, "
        "is_holiday string, holiday_name string")
    for name, df in (("order_items", items), ("order_item_options", options), ("date_dim", dates)):
        df.write.parquet(str(base / "raw" / name))
    spark.stop()
    run = lambda job, *extra: subprocess.run(
        [sys.executable, str(ROOT / "glue" / job), "--base_path", str(base), *extra], check=True)
    run("clean_job.py", "--max_reject_pct", "50")    # 2 of 7 sample rows are bad on purpose
    run("metrics_job.py")
    return base


def read(lake, path):
    return pd.read_parquet(lake / path)


def test_clean_removes_test_app_and_missing_keys(lake):
    rejected = read(lake, "silver/rejected_items").reject_reason.value_counts().to_dict()
    assert rejected == {"test_app": 1, "missing_key": 1}


def test_item_price_is_line_total(lake):
    orders = read(lake, "silver/orders").set_index("order_id")
    assert orders.loc["O1", "order_revenue"] == D("12.49")    # options and quantity are not added again
    assert orders.order_revenue.sum() == D("36.74")


def test_order_date_uses_eastern_time(lake):
    orders = read(lake, "silver/orders").set_index("order_id")
    assert str(orders.loc["O2", "order_date"]) == "2023-02-28"


def test_discount_flag_from_negative_option(lake):
    orders = read(lake, "silver/orders").set_index("order_id")
    assert orders.loc["O3", "has_discount"] and orders.loc["O3", "discount_amount"] == D("1.00")
    assert not orders.loc["O1", "has_discount"]


def test_clv_on_last_day(lake):
    last = read(lake, "gold/customer_daily/dt=2023-02-28").set_index("customer_id")
    assert last.ltv_to_date.to_dict() == {"U1": D("24.49"), "U2": D("5.00")}   # guest order excluded
    assert last.loc["U1", "orders_to_date"] == 2 and last.loc["U1", "is_loyalty_member"]
    assert last.loc["U1", "clv_tier"] == "High" and last.loc["U2", "clv_tier"] == "Low"


def test_clv_is_a_running_total(lake):
    mid = read(lake, "gold/customer_daily/dt=2023-02-15").set_index("customer_id")
    assert mid.loc["U1", "ltv_to_date"] == D("12.49") and mid.loc["U1", "recency_days"] == 36


def test_gold_tables_reconcile(lake):
    for table in ("sales_daily", "location_daily"):
        assert read(lake, f"gold/{table}").revenue.sum() == D("36.74")


def test_clean_fails_when_too_many_rows_rejected(lake):
    result = subprocess.run([sys.executable, str(ROOT / "glue" / "clean_job.py"), "--base_path", str(lake)],
                            capture_output=True, text=True)
    assert result.returncode != 0 and "rows rejected" in result.stderr


def test_generated_holidays_match_source_2023():
    import clean_job
    days = clean_job.holidays(2023)
    assert len(days) == 12 and days[datetime(2023, 11, 23).date()] == "Thanksgiving Day"


def test_state_machine_definition_is_valid_json():
    import deploy
    definition = json.loads(deploy.render_definition("bucket", "arn:aws:sns:us-east-1:1:t"))
    assert "${" not in json.dumps(definition)
    assert {"Ingest", "Clean", "Metrics", "NotifyFailure"} <= set(definition["States"])
