"""Step 10: GlobalPartners dashboard. Reads the gold tables through Athena.

Setup:  py -m pip install streamlit plotly "boto3[crt]"
        aws login
Run:    py -m streamlit run dashboard.py
"""
import io
import os
import re
import time
from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

REGION = "us-east-1"
DATABASE = "globalpartners"
RESULTS = "s3://globalpartners-pipeline-dea/athena-results/"

BLUE, ORANGE, GRAY = "#257de0", "#f47230", "#a3a3a3"
TIERS = ["High", "Medium", "Low"]
SEGMENTS = ["VIP", "Regular", "New", "Churn Risk"]
STATUSES = ["Active", "At risk", "Lapsed"]
WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]

st.set_page_config(page_title="GlobalPartners insights", layout="wide")


# ---------- data ----------
def athena(sql):
    import boto3
    session = boto3.Session(region_name=REGION)
    client = session.client("athena")
    run = client.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": RESULTS})["QueryExecutionId"]
    while True:
        info = client.get_query_execution(QueryExecutionId=run)["QueryExecution"]
        state = info["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(info["Status"].get("StateChangeReason", state))
        time.sleep(0.4)
    bucket, key = info["ResultConfiguration"]["OutputLocation"].removeprefix("s3://").split("/", 1)
    return pd.read_csv(io.BytesIO(session.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()))


@st.cache_data(ttl=3600, show_spinner="Reading from Athena...")
def query(sql):
    local = os.environ.get("GP_LOCAL_GOLD")     # used only to test without AWS
    if local:
        import duckdb
        con = duckdb.connect()
        for t in ("sales_daily", "location_daily"):
            con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{local}/{t}/*.parquet')")
        con.execute("CREATE VIEW customer_daily AS SELECT * FROM "
                    f"read_parquet('{local}/customer_daily/*/*.parquet', hive_partitioning=true)")
        df = pd.read_csv(io.StringIO(con.execute(sql).df().to_csv(index=False)))
    else:
        df = athena(sql)
    for c in df.columns:
        if c == "dt" or (c.endswith("_date") and not c.endswith("_to_date")):
            df[c] = pd.to_datetime(df[c])
    return df


def customers(day):
    return query(f"SELECT * FROM customer_daily WHERE dt = DATE '{day}'")


# ---------- display helpers ----------
def money(v):
    return f"${v:,.0f}" if abs(v) >= 1000 else f"${v:,.2f}"


def store(restaurant_id):
    return "Store " + str(restaurant_id)[-6:]


def finish(fig, height=340, money_axis=None, legend=False):
    fig.update_layout(height=height, margin=dict(l=8, r=24, t=8, b=8), showlegend=legend, bargap=0.35,
                      legend=dict(orientation="h", y=1.08, x=0, title=None), hoverlabel=dict(align="left"))
    fig.update_xaxes(showgrid=money_axis == "x", title=None)
    fig.update_yaxes(showgrid=money_axis != "x", title=None)
    if money_axis:
        fig.update_layout(**{f"{money_axis}axis_tickprefix": "$"})
    st.plotly_chart(fig, width="stretch")


def bars(labels, values, text, horizontal=False, height=340, is_money=True, color=BLUE):
    labels, values = list(labels), list(values)
    xy = dict(x=values, y=labels, orientation="h") if horizontal else dict(x=labels, y=values)
    fig = go.Figure(go.Bar(**xy, text=text, textposition="outside", cliponaxis=False,
                           marker=dict(color=color, cornerradius=4),
                           hovertemplate=("%{y}" if horizontal else "%{x}") + ": %{text}<extra></extra>"))
    if horizontal:
        fig.update_yaxes(autorange="reversed", type="category")
        if values and min(values) >= 0:
            fig.update_xaxes(range=[0, max(max(values), 1) * 1.18])
        elif values:
            pad = (max(max(values), 0) - min(values)) * 0.15
            fig.update_xaxes(range=[min(values) - pad, max(max(values), 0) + pad])
    else:
        fig.update_xaxes(type="category")
    finish(fig, height, ("x" if horizontal else "y") if is_money else None)


def line(x, y, fmt="$,.0f", height=340):
    fig = go.Figure(go.Scatter(x=x, y=y, mode="lines", line=dict(color=BLUE, width=2),
                               hovertemplate="%{x|%b %d, %Y}: %{y:" + fmt + "}<extra></extra>"))
    fig.update_layout(hovermode="x")
    fig.update_yaxes(rangemode="tozero")
    finish(fig, height, "y" if "$" in fmt else None)


def tiles(*items):
    for col, (label, value) in zip(st.columns(len(items)), items):
        col.metric(label, value)


# ---------- pages ----------
def page_clv(day, first, last):
    st.header("1. Customer lifetime value")
    c = customers(day)
    total = c.ltv_to_date.sum()
    tiles(("Customers", f"{len(c):,}"), ("Total CLV", money(total)),
          ("Average CLV", money(c.ltv_to_date.mean())), ("Median CLV", money(c.ltv_to_date.median())))
    t = c.groupby("clv_tier").ltv_to_date.agg(["size", "sum", "mean"]).reindex(TIERS).fillna(0)
    a, b = st.columns(2)
    with a:
        st.subheader("Revenue by CLV tier")
        bars(t.index, t["sum"], [f"{money(v)} ({v / total:.0%})" for v in t["sum"]])
    with b:
        st.subheader("Total CLV over time")
        days = [d.date() for d in pd.date_range(first, day, freq="ME")] + [day]
        listed = ", ".join(f"DATE '{d}'" for d in sorted(set(days)))
        h = query(f"SELECT dt, SUM(ltv_to_date) AS total_clv FROM customer_daily WHERE dt IN ({listed}) "
                  "GROUP BY dt ORDER BY dt")
        line(h.dt, h.total_clv)
    st.subheader("Top 20 customers")
    top = c.nlargest(20, "ltv_to_date")[["customer_id", "ltv_to_date", "orders_to_date", "clv_tier",
                                         "rfm_segment", "churn_status", "last_order_date"]]
    st.dataframe(top, hide_index=True, width="stretch", column_config=COLUMNS)
    st.subheader("One customer's CLV, day by day")
    cid = st.text_input("Customer ID", value=top.customer_id.iloc[0]).strip()
    if not re.fullmatch(r"[0-9a-fA-F]{24}", cid):
        st.error("Enter a 24-character customer ID, such as one from the table above.")
        return
    h = query(f"SELECT dt, ltv_to_date FROM customer_daily WHERE customer_id = '{cid}' "
              f"AND dt <= DATE '{day}' ORDER BY dt")
    if h.empty:
        st.info("This customer has no orders by the selected date.")
    else:
        line(h.dt, h.ltv_to_date, "$,.2f", 300)


def page_segments(day, first, last):
    st.header("2. Customer segmentation (RFM)")
    c = customers(day)
    pick = st.segmented_control("Loyalty status", ["All", "Members", "Non-members"], default="All") or "All"
    if pick != "All":
        c = c[c.is_loyalty_member == (pick == "Members")]
    if c.empty:
        st.info("No customers match this filter.")
        return
    g = c.groupby("rfm_segment").agg(
        customers=("customer_id", "size"), total_clv=("ltv_to_date", "sum"), avg_clv=("ltv_to_date", "mean"),
        avg_orders_12m=("orders_12m", "mean"), avg_spend_12m=("spend_12m", "mean"),
        median_days_since_order=("recency_days", "median")).reindex(SEGMENTS).fillna(0)
    a, b = st.columns(2)
    with a:
        st.subheader("Customers by segment")
        bars(g.index, g.customers, [f"{v:,.0f} ({v / len(c):.0%})" for v in g.customers], is_money=False)
    with b:
        st.subheader("Average spend, last 12 months")
        bars(g.index, g.avg_spend_12m, [money(v) for v in g.avg_spend_12m])
    st.dataframe(g.reset_index(), hide_index=True, width="stretch", column_config=COLUMNS)
    st.caption("VIP: ordered in the last 45 days, with 5+ orders and $75+ in 12 months. New: ordered in the last "
               "45 days, 1-2 orders in 12 months. Churn Risk: no order for 45+ days, 0-2 orders in 12 months. "
               "Regular: everyone else.")
    seg = st.selectbox("List customers in segment", SEGMENTS)
    rows = c[c.rfm_segment == seg].sort_values("ltv_to_date", ascending=False)[
        ["customer_id", "ltv_to_date", "orders_12m", "spend_12m", "recency_days", "is_loyalty_member"]]
    st.dataframe(rows, hide_index=True, width="stretch", height=300, column_config=COLUMNS)
    st.download_button("Download this list", rows.to_csv(index=False), f"{seg.lower().replace(' ', '_')}.csv")


def page_churn(day, first, last):
    st.header("3. Churn indicators")
    c = customers(day)
    n = c.churn_status.value_counts().reindex(STATUSES).fillna(0)
    tiles(("Active (0-45 days)", f"{n['Active']:,.0f}"), ("At risk (46-180 days)", f"{n['At risk']:,.0f}"),
          ("Lapsed (over 180 days)", f"{n['Lapsed']:,.0f}"), ("Share not active", f"{1 - n['Active'] / len(c):.0%}"))
    st.subheader("How the indicators differ by status")
    g = c.groupby("churn_status").agg(
        customers=("customer_id", "size"), median_days_since_order=("recency_days", "median"),
        median_days_between_orders=("avg_days_between_orders", "median"),
        median_spend_change_pct=("spend_change_pct", "median"), avg_orders=("orders_to_date", "mean"),
        avg_clv=("ltv_to_date", "mean")).reindex(STATUSES)
    g["one_order_share"] = c.assign(x=c.orders_to_date == 1).groupby("churn_status").x.mean() * 100
    st.dataframe(g.reset_index(), hide_index=True, width="stretch", column_config=COLUMNS)
    st.caption("Days between orders needs at least 2 orders. Spend change compares the last 90 days with the 90 days "
               "before, and needs spend in the earlier period.")
    st.subheader("Alert list: valuable customers who are slipping")
    low = st.slider("Minimum CLV ($)", 0, 1000, 100, 25)
    alert = c[(c.churn_status == "At risk") & (c.ltv_to_date >= low)].sort_values("ltv_to_date", ascending=False)
    st.write(f"**{len(alert):,} at-risk customers** have spent at least {money(low)}, "
             f"{money(alert.ltv_to_date.sum())} in total.")
    rows = alert[["customer_id", "ltv_to_date", "recency_days", "avg_days_between_orders", "spend_last_90d",
                  "spend_prior_90d", "spend_change_pct"]]
    st.dataframe(rows, hide_index=True, width="stretch", height=350, column_config=COLUMNS)
    st.download_button("Download this list", rows.to_csv(index=False), "at_risk_customers.csv")


def page_sales(day, first, last):
    st.header("4. Sales trends and seasonality")
    s = query("SELECT order_date, restaurant_id, item_category, order_hour, SUM(revenue) AS revenue "
              "FROM sales_daily GROUP BY order_date, restaurant_id, item_category, order_hour")
    cal = query("SELECT DISTINCT order_date, day_of_week, is_holiday, holiday_name FROM sales_daily")
    f1, f2, f3 = st.columns(3)
    rng = f1.date_input("Date range", (first, last), first, last)
    stores = {store(r): r for r in sorted(s.restaurant_id.unique())}
    where = f2.selectbox("Location", ["All"] + list(stores))
    cat = f3.selectbox("Category", ["All"] + sorted(s.item_category.unique()))
    if len(rng) != 2:
        st.info("Choose an end date.")
        return
    s = s[s.order_date.between(pd.Timestamp(rng[0]), pd.Timestamp(rng[1]))]
    if where != "All":
        s = s[s.restaurant_id == stores[where]]
    if cat != "All":
        s = s[s.item_category == cat]
    if s.empty:
        st.info("No sales match these filters.")
        return
    daily = s.groupby("order_date").revenue.sum().reindex(pd.date_range(*rng), fill_value=0)
    tiles(("Revenue", money(daily.sum())), ("Average per day", money(daily.mean())),
          ("Best day", f"{daily.idxmax():%b %d, %Y}"), ("Best day revenue", money(daily.max())))
    grain = st.segmented_control("Show by", ["Day", "Week", "Month"], default="Month") or "Month"
    t = daily.resample({"Day": "D", "Week": "W-MON", "Month": "MS"}[grain],
                       **({"label": "left", "closed": "left"} if grain == "Week" else {})).sum()
    st.subheader(f"Revenue by {grain.lower()}")
    line(t.index, t.values)
    st.caption("The first and last periods may be incomplete.")
    a, b = st.columns(2)
    with a:
        st.subheader("Top categories")
        k = s.groupby("item_category").revenue.sum().nlargest(10)
        bars(k.index, k, [money(v) for v in k], horizontal=True, height=400)
    with b:
        st.subheader("Holidays vs. a normal day")
        days = daily.to_frame("rev").join(cal.set_index("order_date")[["is_holiday", "holiday_name"]])
        normal = days.rev.where(days.is_holiday != True)  # noqa: E712 (missing days count as normal)
        base = pd.concat([normal.shift(k) for k in (-28, -21, -14, -7, 7, 14, 21, 28)], axis=1).mean(axis=1)
        h = days.assign(base=base)[lambda d: (d.is_holiday == True) & (d.base > 0)]  # noqa: E712
        h = h.groupby("holiday_name")[["rev", "base"]].sum()
        if h.empty:
            st.info("No holidays in this selection.")
        else:
            p = ((h.rev / h.base - 1) * 100).sort_values(ascending=False)
            bars(p.index, p, [f"{v:+.0f}%" for v in p], horizontal=True, height=400, is_money=False,
                 color=[BLUE if v >= 0 else ORANGE for v in p])
            st.caption("Compared with the same weekday in the 4 weeks before and after. "
                       "Holidays with no sales at that point may be closures.")
    a, b = st.columns(2)
    with a:
        st.subheader("Average revenue by weekday")
        w = daily.groupby(daily.index.day_name()).mean().reindex(WEEKDAYS).fillna(0)
        bars([d[:3] for d in w.index], w, [money(v) for v in w])
    with b:
        st.subheader("Share of revenue by hour (Eastern)")
        r = s.groupby("order_hour").revenue.sum().reindex(range(24), fill_value=0)
        fig = go.Figure(go.Bar(x=[f"{i % 12 or 12}{'am' if i < 12 else 'pm'}" for i in r.index],
                               y=r / r.sum() * 100, marker=dict(color=BLUE, cornerradius=4),
                               hovertemplate="%{x}: %{y:.1f}%<extra></extra>"))
        fig.update_yaxes(ticksuffix="%")
        finish(fig)


def page_loyalty(day, first, last):
    st.header("5. Loyalty program impact")
    c = customers(day)
    c["group"] = c.is_loyalty_member.map({True: "Members", False: "Non-members"})
    g = c.groupby("group").agg(
        customers=("customer_id", "size"), total_clv=("ltv_to_date", "sum"), avg_clv=("ltv_to_date", "mean"),
        median_clv=("ltv_to_date", "median"), orders=("orders_to_date", "sum"),
        avg_orders=("orders_to_date", "mean")).reindex(["Members", "Non-members"])
    g["avg_order_value"] = g.total_clv / g.orders
    g["repeat_rate"] = c.assign(x=c.orders_to_date > 1).groupby("group").x.mean() * 100
    colors = [BLUE, GRAY]
    charts = [("Average lifetime value", "avg_clv", money, True), ("Average order value", "avg_order_value", money, True),
              ("Orders per customer", "avg_orders", lambda v: f"{v:.1f}", False),
              ("Customers with 2+ orders", "repeat_rate", lambda v: f"{v:.0f}%", False)]
    for col, (title, field, fmt, is_money) in zip(st.columns(4), charts):
        with col:
            st.subheader(title)
            bars(g.index, g[field].fillna(0), [fmt(v) for v in g[field].fillna(0)], is_money=is_money, color=colors, height=300)
    st.dataframe(g.drop(columns="orders").reset_index(), hide_index=True, width="stretch", column_config=COLUMNS)
    st.caption("A member is a customer with at least one loyalty order by the selected date. This shows a difference, "
               "not a cause: frequent customers may be more likely to join, and more orders mean more chances to use a card.")


def page_locations(day, first, last):
    st.header("6. Location performance")
    rng = st.date_input("Date range", (first, last), first, last)
    if len(rng) != 2:
        st.info("Choose an end date.")
        return
    g = query("SELECT restaurant_id, SUM(revenue) AS revenue, SUM(orders) AS orders, "
              "COUNT(DISTINCT order_date) AS days_with_orders, MIN(order_date) AS first_sale_date, "
              "MAX(order_date) AS last_sale_date FROM location_daily "
              f"WHERE order_date BETWEEN DATE '{rng[0]}' AND DATE '{rng[1]}' GROUP BY restaurant_id")
    if g.empty:
        st.info("No sales in this date range.")
        return
    g = g.sort_values("revenue", ascending=False).reset_index(drop=True)
    g.insert(0, "rank", g.index + 1)
    g.insert(1, "location", g.restaurant_id.map(store))
    g["avg_order_value"] = g.revenue / g.orders
    g["orders_per_day"] = g.orders / g.days_with_orders
    g["orders_per_week"] = g.orders_per_day * 7
    tiles(("Locations", len(g)), ("Revenue", money(g.revenue.sum())),
          ("Average order value", money(g.revenue.sum() / g.orders.sum())),
          ("Top location's share", f"{g.revenue.iloc[0] / g.revenue.sum():.0%}"))
    st.subheader("Locations ranked by revenue")
    bars(g.location, g.revenue, [money(v) for v in g.revenue], horizontal=True, height=90 + 26 * len(g))
    st.dataframe(g, hide_index=True, width="stretch", column_config=COLUMNS)
    st.caption("Orders per day counts only days with at least one order, so newer locations compare fairly. "
               "Locations use the last 6 characters of the restaurant ID, because the data has no names.")


def page_discounts(day, first, last):
    st.header("7. Pricing and discounts")
    g = query("SELECT SUM(revenue) AS revenue, SUM(orders) AS orders, SUM(discounted_orders) AS discounted_orders, "
              "SUM(discounted_revenue) AS discounted_revenue, SUM(discount_amount) AS discount_amount "
              "FROM location_daily").iloc[0]
    tiles(("Total orders", f"{g.orders:,.0f}"), ("Discounted orders", f"{g.discounted_orders:,.0f}"),
          ("Discount amount", money(g.discount_amount)), ("Net revenue", money(g.revenue)))
    if g.discounted_orders == 0:
        st.info("**The source data has no discounts.** The pipeline looks for a negative option_price, as the "
                "requirements define a discount, and finds none. This page fills in if discounted orders arrive.")
        return
    full_orders, full_rev = g.orders - g.discounted_orders, g.revenue - g.discounted_revenue
    a, b = st.columns(2)
    with a:
        st.subheader("Net revenue")
        v = [g.discounted_revenue, full_rev]
        bars(["Discounted", "Full price"], v, [money(x) for x in v], color=[BLUE, GRAY])
    with b:
        st.subheader("Average order value")
        v = [g.discounted_revenue / g.discounted_orders, full_rev / full_orders if full_orders else 0]
        bars(["Discounted", "Full price"], v, [money(x) for x in v], color=[BLUE, GRAY])
    st.caption("Profit is not shown, because the data has no costs.")


def col(label, kind="number", fmt=None):
    c = st.column_config
    return {"number": c.NumberColumn, "date": c.DateColumn, "check": c.CheckboxColumn,
            "text": c.TextColumn}[kind](label, **({"format": fmt} if fmt else {}))


COLUMNS = {
    "customer_id": col("Customer ID", "text"), "ltv_to_date": col("CLV", fmt="$%.2f"),
    "orders_to_date": col("Orders"), "clv_tier": col("CLV tier", "text"), "rfm_segment": col("Segment", "text"),
    "churn_status": col("Churn status", "text"), "last_order_date": col("Last order", "date"),
    "customers": col("Customers"), "total_clv": col("Total CLV", fmt="$%.0f"), "avg_clv": col("Average CLV", fmt="$%.2f"),
    "median_clv": col("Median CLV", fmt="$%.2f"), "avg_orders_12m": col("Avg orders, 12 mo", fmt="%.1f"),
    "avg_spend_12m": col("Avg spend, 12 mo", fmt="$%.2f"), "median_days_since_order": col("Median days since order", fmt="%.0f"),
    "orders_12m": col("Orders, 12 mo"), "spend_12m": col("Spend, 12 mo", fmt="$%.2f"),
    "recency_days": col("Days since order"), "is_loyalty_member": col("Loyalty member", "check"),
    "median_days_between_orders": col("Median days between orders", fmt="%.0f"),
    "median_spend_change_pct": col("Median spend change", fmt="%.0f%%"), "avg_orders": col("Avg orders", fmt="%.1f"),
    "one_order_share": col("Ordered only once", fmt="%.0f%%"), "avg_days_between_orders": col("Avg days between orders", fmt="%.1f"),
    "spend_last_90d": col("Last 90 days", fmt="$%.2f"), "spend_prior_90d": col("Prior 90 days", fmt="$%.2f"),
    "spend_change_pct": col("Spend change", fmt="%.0f%%"), "group": col("Group", "text"),
    "avg_order_value": col("Avg order value", fmt="$%.2f"), "repeat_rate": col("With 2+ orders", fmt="%.0f%%"),
    "rank": col("Rank"), "location": col("Location", "text"), "restaurant_id": col("Restaurant ID", "text"),
    "revenue": col("Revenue", fmt="$%.0f"), "orders": col("Orders"), "days_with_orders": col("Days with orders"),
    "first_sale_date": col("First sale", "date"), "last_sale_date": col("Last sale", "date"),
    "orders_per_day": col("Orders per day", fmt="%.1f"), "orders_per_week": col("Orders per week", fmt="%.0f"),
}
PAGES = {"1. Customer lifetime value": page_clv, "2. Segmentation (RFM)": page_segments,
         "3. Churn indicators": page_churn, "4. Sales trends": page_sales, "5. Loyalty impact": page_loyalty,
         "6. Location performance": page_locations, "7. Pricing and discounts": page_discounts}


def main():
    st.sidebar.title("GlobalPartners")
    page = st.sidebar.radio("Metric", list(PAGES))
    try:
        span = query("SELECT MIN(order_date) AS first_date, MAX(order_date) AS last_date FROM location_daily").iloc[0]
        first, last = span.first_date.date(), span.last_date.date()
        day = last
        if page[0] in "1235":
            day = st.sidebar.date_input("Customer data as of", last, first, last)
        st.sidebar.caption(f"Orders from {first:%b %d, %Y} to {last:%b %d, %Y}. Test orders are excluded. Customer pages "
                           "leave out orders with no customer ID, so their totals are lower than total sales.")
        PAGES[page](day, first, last)
    except Exception as e:
        st.error(f"Could not load this page: {e}")
        st.write("If this mentions credentials or an expired token, run `aws login` in PowerShell, then refresh this page.")


main()
