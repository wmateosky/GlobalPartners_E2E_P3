"""Glue job 1 (step 5): copy the three SQL Server tables to s3://<bucket>/raw/ as Parquet.

Job parameters:
  --bucket           your bucket name, without s3://
  --connection_name  globalpartners-sqlserver
Each run replaces the raw copy, so a failed run can simply be run again.
"""
import sys

from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

TABLES = ["order_items", "order_item_options", "date_dim"]
DATABASE = "globalpartners"

args = getResolvedOptions(sys.argv, ["bucket", "connection_name"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")

conf = glue.extract_jdbc_conf(connection_name=args["connection_name"])
server = conf["url"].split("//", 1)[1].split("/")[0].split(";")[0]   # host:port
url = f"jdbc:sqlserver://{server};databaseName={DATABASE};encrypt=true;trustServerCertificate=true"

for table in TABLES:
    df = (
        spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", f"dbo.{table}")
        .option("user", conf["user"])
        .option("password", conf["password"])
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .option("fetchsize", 10000)
        .load()
        .cache()
    )
    source_rows = df.count()
    if source_rows == 0:
        raise ValueError(f"{table}: source table is empty, raw copy left unchanged")
    path = f"s3://{args['bucket']}/raw/{table}/"
    df.coalesce(1).write.mode("overwrite").parquet(path)
    written = spark.read.parquet(path).count()
    if written != source_rows:
        raise ValueError(f"{table}: source has {source_rows} rows, S3 has {written}")
    print(f"OK {table}: {written} rows -> {path}")
    df.unpersist()
