"""Step 3: create the three source tables on RDS SQL Server and load the CSVs.

Setup:  py -m pip install pymssql
Run:    py load_to_rds.py        (from the folder that holds the three CSV files)

It asks for the RDS endpoint and password. The password is not shown or saved.
Safe to rerun: each run drops and reloads the three tables.
"""
import csv
import getpass
import glob
import sys

DATABASE = "globalpartners"
USER = "admin"
BATCH = 500

TABLES = {
    "order_items": (203519, """
        app_name VARCHAR(50), restaurant_id VARCHAR(24), creation_time_utc DATETIME2(3),
        order_id VARCHAR(24), user_id VARCHAR(24), printed_card_number VARCHAR(20),
        is_loyalty VARCHAR(5), currency VARCHAR(3), lineitem_id VARCHAR(24),
        item_category VARCHAR(100), item_name VARCHAR(100),
        item_price DECIMAL(10,2), item_quantity INT"""),
    "order_item_options": (193017, """
        order_id VARCHAR(24), lineitem_id VARCHAR(24), option_group_name VARCHAR(50),
        option_name NVARCHAR(100), option_price DECIMAL(10,2), option_quantity INT"""),
    "date_dim": (365, """
        date_key VARCHAR(10), [year] INT, [month] INT, [week] INT,
        day_of_week VARCHAR(10), is_weekend VARCHAR(5), is_holiday VARCHAR(5),
        holiday_name VARCHAR(50)"""),
}


def find_csv(table):
    """Accept the plain name or a prefixed one, such as 057ae259-order_item_options.csv."""
    hits = sorted(set(glob.glob(f"{table}.csv") + glob.glob(f"*-{table}.csv")))
    if len(hits) != 1:
        sys.exit(f"Expected one file for {table}.csv in this folder, found: {hits or 'none'}")
    return hits[0]


def read_rows(path):
    """Yield header, then rows. The csv module handles line breaks inside item names."""
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = [h.strip().lower() for h in next(reader)]
        yield header
        time_col = header.index("creation_time_utc") if "creation_time_utc" in header else None
        for row in reader:
            if not row:
                continue
            if len(row) != len(header):
                sys.exit(f"{path}: line {reader.line_num} has {len(row)} columns, expected {len(header)}")
            if time_col is not None:
                row[time_col] = row[time_col].rstrip("Z")   # value stays in UTC
            yield tuple(row)


def load_table(cur, table, path):
    expected, columns = TABLES[table]
    cur.execute(f"DROP TABLE IF EXISTS dbo.{table}; CREATE TABLE dbo.{table} ({columns});")
    rows = read_rows(path)
    header = next(rows)
    prefix = f"INSERT INTO dbo.{table} ({', '.join(f'[{h}]' for h in header)}) VALUES "
    one = "(" + ", ".join(["%s"] * len(header)) + ")"

    def flush(batch):
        cur.execute(prefix + ", ".join([one] * len(batch)), tuple(v for r in batch for v in r))

    batch, sent = [], 0
    for row in rows:
        batch.append(row)
        if len(batch) == BATCH:
            flush(batch)
            sent += len(batch)
            batch = []
            print(f"\r  {table}: {sent:,} rows", end="", flush=True)
    if batch:
        flush(batch)
    cur.execute(f"SELECT COUNT(*) FROM dbo.{table}")
    actual = cur.fetchone()[0]
    print(f"\r  {table}: {actual:,} rows, expected {expected:,} -> {'OK' if actual == expected else 'MISMATCH'}")
    return actual == expected


def main():
    import pymssql
    paths = {t: find_csv(t) for t in TABLES}
    server = input("RDS endpoint: ").strip()
    password = getpass.getpass(f"Password for {USER}: ")
    args = dict(server=server, port=1433, user=USER, password=password,
                login_timeout=15, encryption="require")

    with pymssql.connect(database="master", autocommit=True, **args) as conn:
        conn.cursor().execute(f"IF DB_ID('{DATABASE}') IS NULL CREATE DATABASE [{DATABASE}]")

    with pymssql.connect(database=DATABASE, **args) as conn:
        ok = True
        for table, path in paths.items():
            ok = load_table(conn.cursor(), table, path) and ok
            conn.commit()
    if not ok:
        sys.exit("Row counts do not match. Do not continue to step 4.")
    print("All three tables loaded.")


if __name__ == "__main__":
    main()
