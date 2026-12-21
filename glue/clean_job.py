"""Glue job 2 (step 6): clean the raw tables. raw/ -> silver/

Job parameters:
  --bucket           your bucket name, without s3://
  --max_reject_pct   optional. Fail if more rows than this are removed (default 5)

Writes:
  silver/order_items/      one row per valid item, with local order date and hour
  silver/orders/           one row per order, with order total and discount flag
  silver/date_dim/         calendar for 2020-2024 (the source covers only 2023)
  silver/rejected_items/   rows that were removed, with the reason
Each run rebuilds all four, so a failed run can simply be run again.
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import SparkSession, functions as F

BUSINESS_TZ = "America/New_York"
CALENDAR_START, CALENDAR_END = date(2020, 1, 1), date(2024, 12, 31)
MONEY = "decimal(18,2)"


def arguments():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket")
    ap.add_argument("--base_path")          # for local testing only
    ap.add_argument("--max_reject_pct", type=float, default=5.0)
    args, _ = ap.parse_known_args()         # Glue passes extra arguments
    if args.base_path:
        return args, args.base_path.rstrip("/")
    if not args.bucket:
        raise ValueError("Add the job parameter --bucket")
    return args, "s3://" + args.bucket.replace("s3://", "").strip("/ ")


def clean_items(raw):
    text = lambda c: F.nullif(F.trim(F.col(c).cast("string")), F.lit(""))
    items = raw.select(
        text("app_name").alias("app_name"),
        text("restaurant_id").alias("restaurant_id"),
        text("order_id").alias("order_id"),
        text("lineitem_id").alias("lineitem_id"),
        text("user_id").alias("customer_id"),
        F.col("creation_time_utc").cast("timestamp").alias("order_ts_utc"),
        F.upper(text("is_loyalty")).eqNullSafe("TRUE").alias("is_loyalty"),
        F.coalesce(text("item_category"), F.lit("Unknown")).alias("item_category"),
        F.regexp_replace(text("item_name"), r"\s+", " ").alias("item_name"),
        F.col("item_price").cast(MONEY).alias("line_revenue"),
        F.col("item_quantity").cast("int").alias("item_quantity"),
    )
    local = F.from_utc_timestamp("order_ts_utc", BUSINESS_TZ)
    reason = (
        F.when(F.col("app_name").contains("DEVELOPMENT"), "test_app")
        .when(F.col("order_id").isNull() | F.col("lineitem_id").isNull(), "missing_key")
        .when(F.col("order_ts_utc").isNull(), "missing_timestamp")
        .when(F.col("line_revenue").isNull() | (F.col("line_revenue") < 0), "bad_price")
        .when(F.col("item_quantity").isNull() | (F.col("item_quantity") <= 0), "bad_quantity")
    )
    return (items.withColumn("order_date", F.to_date(local))
            .withColumn("order_hour", F.hour(local))
            .withColumn("reject_reason", reason))


def build_orders(items, raw_options):
    """item_price is a LINE TOTAL: it already includes quantity and options.
    Options are used only to find discounts (a negative option_price)."""
    discounts = (
        raw_options.where(F.col("option_price") < 0).groupBy("order_id")
        .agg(F.sum(-F.col("option_price") * F.col("option_quantity")).alias("discount_amount"))
    )
    return (
        items.groupBy("order_id").agg(
            F.first("customer_id", ignorenulls=True).alias("customer_id"),
            F.first("restaurant_id").alias("restaurant_id"),
            F.max("is_loyalty").alias("is_loyalty"),
            F.min("order_ts_utc").alias("order_ts_utc"),
            F.min("order_date").alias("order_date"),
            F.sum("line_revenue").cast(MONEY).alias("order_revenue"),
            F.count("*").alias("line_count"),
        )
        .join(discounts, "order_id", "left")
        .withColumn("discount_amount", F.coalesce("discount_amount", F.lit(0)).cast(MONEY))
        .withColumn("has_discount", F.col("discount_amount") > 0)
    )


def holidays(year):
    """Same holidays and names as the source date_dim."""
    def nth(month, weekday, n):             # Monday = 0; n = -1 means the last one
        if n > 0:
            first = date(year, month, 1)
            return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))
        last = date(year, month + 1, 1) - timedelta(days=1)
        return last - timedelta(days=(last.weekday() - weekday) % 7)

    fixed = [(date(year, 1, 1), "New Year's Day"), (date(year, 7, 4), "Indep. Day"),
             (date(year, 11, 11), "Veterans Day"), (date(year, 12, 25), "Christmas")]
    if year >= 2021:                        # federal holiday since 2021
        fixed.append((date(year, 6, 19), "Juneteenth"))
    out = dict(fixed)
    for day, name in fixed:                 # the source adds a Monday only for Sunday holidays
        if day.weekday() == 6:
            out[day + timedelta(days=1)] = f"{name} Observed"
    out.update({nth(1, 0, 3): "Martin Luther King Jr.", nth(2, 0, 3): "Washington's Birthday",
                nth(5, 0, -1): "Memorial Day", nth(9, 0, 1): "Labor Day",
                nth(10, 0, 2): "Columbus Day", nth(11, 3, 4): "Thanksgiving Day"})
    return out


def build_calendar(spark, raw_dates):
    """Keep the source rows as they are; generate the years that the source lacks."""
    schema = ("date_key date, year int, month int, week int, day_of_week string, "
              "is_weekend boolean, is_holiday boolean, holiday_name string")
    rows, day, names = [], CALENDAR_START, {}
    while day <= CALENDAR_END:
        if day.year not in names:
            names[day.year] = holidays(day.year)
        name = names[day.year].get(day)
        rows.append((day, day.year, day.month, day.isocalendar()[1], day.strftime("%A"),
                     day.weekday() >= 5, name is not None, name))
        day += timedelta(days=1)
    generated = spark.createDataFrame(rows, schema)
    flag = lambda c: F.upper(F.trim(F.col(c).cast("string"))) == "TRUE"
    source = raw_dates.select(
        F.to_date("date_key", "dd-MM-yyyy").alias("date_key"),
        F.col("year").cast("int"), F.col("month").cast("int"), F.col("week").cast("int"),
        "day_of_week", flag("is_weekend").alias("is_weekend"),
        flag("is_holiday").alias("is_holiday"),
        F.nullif(F.trim("holiday_name"), F.lit("")).alias("holiday_name"))
    return (source.unionByName(generated.join(source, "date_key", "left_anti"))
            .withColumn("week_start_date", F.to_date(F.date_trunc("week", "date_key"))))


def check(ok, message):
    if not ok:
        raise ValueError(f"DATA QUALITY FAILURE: {message}")


def main():
    args, base = arguments()
    spark = SparkSession.builder.appName("clean_job").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    raw = lambda t: spark.read.parquet(f"{base}/raw/{t}/")
    save = lambda df, t: df.coalesce(1).write.mode("overwrite").parquet(f"{base}/silver/{t}/")

    items = clean_items(raw("order_items")).cache()
    good = items.where("reject_reason IS NULL").drop("reject_reason")
    total, kept = items.count(), good.count()
    check(kept > 0, "no valid order items")
    check(kept == good.select("order_id", "lineitem_id").distinct().count(), "duplicate order items")
    check((total - kept) / total * 100 <= args.max_reject_pct,
          f"{total - kept} of {total} rows rejected, limit is {args.max_reject_pct}%")

    orders = build_orders(good, raw("order_item_options")).cache()
    calendar = build_calendar(spark, raw("date_dim")).cache()
    check(calendar.count() == calendar.select("date_key").distinct().count(), "duplicate dates")
    uncovered = orders.join(calendar, orders.order_date == calendar.date_key, "left_anti").count()
    check(uncovered == 0, f"{uncovered} orders fall outside the calendar; extend CALENDAR_END")
    item_total = good.agg(F.sum("line_revenue")).first()[0]
    order_total = orders.agg(F.sum("order_revenue")).first()[0]
    check(item_total == order_total, f"items {item_total} != orders {order_total}")

    save(items.where("reject_reason IS NOT NULL"), "rejected_items")
    save(good, "order_items")
    save(calendar, "date_dim")
    save(orders, "orders")
    print(f"OK items kept: {kept}, rejected: {total - kept}")
    print(f"OK orders: {orders.count()}, revenue: {order_total}")
    print(f"OK calendar days: {calendar.count()}")


if __name__ == "__main__":
    main()
