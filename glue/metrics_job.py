"""Glue job 3 (step 7): calculate the metrics. silver/ -> gold/

Job parameters:
  --bucket      your bucket name, without s3://
  --days_back   optional. 0 (default) rebuilds every day; 3 rebuilds the last 3 days
  --end_date    optional, YYYY-MM-DD. Default: the last order date in the data

Writes:
  gold/customer_daily/   metrics 1, 2, 3, 5: one row per customer per day
  gold/sales_daily/      metric 4: date x location x category x hour
  gold/location_daily/   metrics 6, 7: date x location
"""
import argparse
from datetime import date, timedelta

from pyspark.sql import SparkSession, Window, functions as F

MONEY = "decimal(18,2)"
ACTIVE_DAYS, LAPSED_DAYS = 45, 180      # churn: Active <= 45 < At risk <= 180 < Lapsed
FREQ_HIGH, FREQ_LOW = 5, 2              # orders in 12 months: High >= 5, Low <= 2
MONEY_HIGH, MONEY_LOW = 75, 25          # spend in 12 months: High >= $75, Low < $25


def arguments():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket")
    ap.add_argument("--base_path")      # for local testing only
    ap.add_argument("--days_back", type=int, default=0)
    ap.add_argument("--end_date")
    args, _ = ap.parse_known_args()     # Glue passes extra arguments
    if args.base_path:
        return args, args.base_path.rstrip("/")
    if not args.bucket:
        raise ValueError("Add the job parameter --bucket")
    return args, "s3://" + args.bucket.replace("s3://", "").strip("/ ")


def build_customer_daily(orders, start, end):
    by_day = (
        orders.where(F.col("customer_id").isNotNull() & (F.col("order_date") <= F.lit(end)))
        .groupBy("customer_id", "order_date")
        .agg(F.sum("order_revenue").alias("rev"), F.count("*").alias("cnt"),
             F.max(F.col("is_loyalty").cast("int")).alias("loyal"))
    )
    # Each order day changes the balances on that day, and again when it leaves a time
    # window (90, 180, 365 days). Summing the changes gives every balance on every day.
    r, n = F.col("rev"), F.col("cnt")
    zero = F.lit(0).cast("decimal(28,2)")
    def change(offset, ltv, orders_, m12, f12, s90, p90, loyal, order_day):
        return F.struct(
            F.date_add("order_date", offset).alias("d"), ltv.alias("ltv"), orders_.alias("orders"),
            m12.alias("m12"), f12.alias("f12"), s90.alias("s90"), p90.alias("p90"),
            loyal.alias("loyal"), order_day.alias("order_day"))
    r = r.cast("decimal(28,2)")
    none, no_date, no_loyal = F.lit(0).cast("long"), F.lit(None).cast("date"), F.lit(0)
    changes = by_day.select("customer_id", F.explode(F.array(
        change(0, r, n, r, n, r, zero, F.col("loyal"), F.col("order_date")),
        change(90, zero, none, zero, none, -r, r, no_loyal, no_date),
        change(180, zero, none, zero, none, zero, -r, no_loyal, no_date),
        change(365, zero, none, -r, -n, zero, zero, no_loyal, no_date),
    )).alias("c")).select("customer_id", "c.*").where(F.col("d") <= F.lit(end))

    balances = ["ltv", "orders", "m12", "f12", "s90", "p90"]
    daily_change = changes.groupBy("customer_id", "d").agg(
        *[F.sum(c).alias(c) for c in balances],
        F.max("loyal").alias("loyal"), F.max("order_day").alias("order_day"))
    w = Window.partitionBy("customer_id").orderBy("d")
    to_date = w.rowsBetween(Window.unboundedPreceding, 0)
    state = (
        daily_change.select(
            "customer_id", "d",
            F.col("ltv").alias("day_rev"), F.col("orders").alias("day_orders"),
            *[F.sum(c).over(to_date).alias(c) for c in balances],
            F.max("loyal").over(to_date).alias("loyal"),
            F.max("order_day").over(to_date).alias("last_order_date"),
            F.min("d").over(Window.partitionBy("customer_id")).alias("first_order_date"),
            F.coalesce(F.date_sub(F.lead("d").over(w), 1), F.lit(end)).alias("valid_to"))
        .withColumn("from_d", F.greatest("d", F.lit(start)))
        .where(F.col("from_d") <= F.col("valid_to"))
        .withColumn("snapshot_date", F.explode(F.sequence("from_d", "valid_to")))
    )

    on_day = F.col("snapshot_date") == F.col("d")
    recency = F.date_diff("snapshot_date", "last_order_date")
    f12, m12 = F.col("f12"), F.col("m12")
    pct = F.percent_rank().over(Window.partitionBy("snapshot_date").orderBy("ltv"))
    out = state.withColumn("recency_days", recency).withColumn("p", pct).select(
        "snapshot_date", "customer_id", "first_order_date", "last_order_date",
        (F.col("loyal") == 1).alias("is_loyalty_member"),
        # Metric 1: CLV
        F.when(on_day, F.col("day_rev")).otherwise(0).cast(MONEY).alias("revenue_on_day"),
        F.when(on_day, F.col("day_orders")).otherwise(0).cast("int").alias("orders_on_day"),
        F.col("ltv").cast(MONEY).alias("ltv_to_date"),
        F.col("orders").cast("int").alias("orders_to_date"),
        F.when(F.col("p") >= 0.8, "High").when(F.col("p") < 0.2, "Low")
        .otherwise("Medium").alias("clv_tier"),
        # Metric 2: RFM
        "recency_days", f12.cast("int").alias("orders_12m"), m12.cast(MONEY).alias("spend_12m"),
        F.when(F.col("recency_days") <= ACTIVE_DAYS, "High")
        .when(F.col("recency_days") <= LAPSED_DAYS, "Medium").otherwise("Low").alias("recency_level"),
        F.when(f12 >= FREQ_HIGH, "High").when(f12 <= FREQ_LOW, "Low")
        .otherwise("Medium").alias("frequency_level"),
        F.when(m12 >= MONEY_HIGH, "High").when(m12 < MONEY_LOW, "Low")
        .otherwise("Medium").alias("monetary_level"),
        # Metric 3: churn
        F.when(F.col("orders") > 1, F.round(
            F.date_diff("last_order_date", "first_order_date") / (F.col("orders") - 1), 1))
        .cast("double").alias("avg_days_between_orders"),
        F.col("s90").cast(MONEY).alias("spend_last_90d"),
        F.col("p90").cast(MONEY).alias("spend_prior_90d"),
        F.when(F.col("p90") > 0, F.round((F.col("s90") - F.col("p90")) / F.col("p90") * 100, 1))
        .cast("double").alias("spend_change_pct"),
        F.when(F.col("recency_days") <= ACTIVE_DAYS, "Active")
        .when(F.col("recency_days") <= LAPSED_DAYS, "At risk").otherwise("Lapsed").alias("churn_status"),
    )
    recent = F.col("recency_level") == "High"
    return out.withColumn("rfm_segment",
        F.when(recent & (F.col("frequency_level") == "High") & (F.col("monetary_level") == "High"), "VIP")
        .when(recent & (F.col("frequency_level") == "Low"), "New")
        .when(~recent & (F.col("frequency_level") == "Low"), "Churn Risk")
        .otherwise("Regular"))


def build_sales_daily(items, calendar):
    return (
        items.groupBy("order_date", "restaurant_id", "item_category", "order_hour")
        .agg(F.sum("line_revenue").cast(MONEY).alias("revenue"),
             F.sum("item_quantity").alias("items_sold"))
        .join(F.broadcast(calendar.withColumnRenamed("date_key", "order_date")), "order_date")
    )


def build_location_daily(orders):
    disc = F.col("has_discount")
    return orders.groupBy("order_date", "restaurant_id").agg(
        F.sum("order_revenue").cast(MONEY).alias("revenue"),
        F.count("*").alias("orders"),
        F.sum(disc.cast("int")).alias("discounted_orders"),
        F.sum(F.when(disc, F.col("order_revenue")).otherwise(0)).cast(MONEY).alias("discounted_revenue"),
        F.sum("discount_amount").cast(MONEY).alias("discount_amount"))


def check(ok, message):
    if not ok:
        raise ValueError(f"DATA QUALITY FAILURE: {message}")


def main():
    args, base = arguments()
    spark = SparkSession.builder.appName("metrics_job").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    silver = lambda t: spark.read.parquet(f"{base}/silver/{t}/")
    orders = silver("orders").cache()

    first, last = orders.agg(F.min("order_date"), F.max("order_date")).first()
    end = date.fromisoformat(args.end_date) if args.end_date else last
    start = max(first, end - timedelta(days=args.days_back - 1)) if args.days_back > 0 else first
    check(start <= end, f"end_date {end} is before the first order {first}")

    # snapshot_date stays inside the files and is also the folder name (dt), so the same
    # files work in Athena and in Redshift. Only the days that are rebuilt are replaced.
    path = f"{base}/gold/customer_daily/"
    (build_customer_daily(orders, start, end)
     .withColumn("dt", F.col("snapshot_date")).repartition("dt")
     .write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
     .partitionBy("dt").parquet(path))
    sales = build_sales_daily(silver("order_items"), silver("date_dim"))
    sales.coalesce(1).write.mode("overwrite").parquet(f"{base}/gold/sales_daily/")
    build_location_daily(orders).coalesce(1).write.mode("overwrite").parquet(f"{base}/gold/location_daily/")

    # Reconcile every gold table to silver orders.
    total = orders.agg(F.sum("order_revenue")).first()[0]
    for table in ("sales_daily", "location_daily"):
        got = spark.read.parquet(f"{base}/gold/{table}/").agg(F.sum("revenue")).first()[0]
        check(got == total, f"{table} revenue {got} != orders {total}")
    expected = orders.where(F.col("customer_id").isNotNull() & (F.col("order_date") <= F.lit(end))) \
        .agg(F.countDistinct("customer_id"), F.sum("order_revenue")).first()
    actual = spark.read.parquet(path).where(F.col("dt") == F.lit(end)) \
        .agg(F.count("*"), F.sum("ltv_to_date")).first()
    check(tuple(expected) == tuple(actual), f"customer_daily {tuple(actual)} != orders {tuple(expected)}")
    print(f"OK customer_daily {start} to {end}: {actual[0]} customers, CLV {actual[1]}")
    print(f"OK sales_daily and location_daily: revenue {total}")


if __name__ == "__main__":
    main()
