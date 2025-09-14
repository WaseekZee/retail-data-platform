# streaming_etl/spark_batch_etl.py
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_date, max as max_, date_format, col

# --- Config ---
JDBC_URL = "jdbc:postgresql://localhost:5432/retail_dw"
JDBC_PROPS = {
    "user": "retail",
    "password": "retailpwd",
    "driver": "org.postgresql.Driver"
}
PIPELINE_NAME = "batch_fact_sales"

# Helpful on Windows; harmless elsewhere
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")

spark = (
    SparkSession.builder
    .appName("BatchETL_FactSales")
    # .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")  # remove this
    .config("spark.jars", r"E:\Data Enginnering\retail-data-platform\libs\postgresql-42.7.3.jar")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.blockManager.port", "0")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

# 1) Read last watermark AS EPOCH-MILLISECONDS (BIGINT) and force exactly one row
wm_query = f"""
(
  SELECT COALESCE(
           (SELECT CAST(EXTRACT(EPOCH FROM last_max_event_ts) * 1000 AS BIGINT)
              FROM etl_state
             WHERE pipeline = '{PIPELINE_NAME}'),
           0
         ) AS last_ms
) s
"""
wm_df = (spark.read.format("jdbc")
         .option("url", JDBC_URL)
         .option("dbtable", wm_query)
         .options(**JDBC_PROPS)
         .load())

row = wm_df.first()  # single action
last_ms = int(row["last_ms"]) if row and row["last_ms"] is not None else 0

# 2) Pull only NEW rows from the streaming table since watermark
# Use the ms watermark inside Postgres to create a timestamp
src_query = f"(SELECT * FROM sales_stream WHERE event_ts > TO_TIMESTAMP({last_ms}/1000.0)) t"
src_df = (spark.read.format("jdbc")
          .option("url", JDBC_URL)
          .option("dbtable", src_query)
          .options(**JDBC_PROPS)
          .load())

if src_df.rdd.isEmpty():
    print("No new rows to load. Done.")
    spark.stop()
    raise SystemExit(0)

# 3) Transform → derive event_date (for partition routing)
fact_df = (src_df
           .withColumn("event_date", to_date(col("event_ts")))
           .select(
               "event_time",
               "event_date",
               "store_id",
               "product_id",
               "product_name",
               "unit_price",
               "quantity",
               "currency",
               "transaction_id",
               "channel",
               "total_amount"
           )
           .dropDuplicates(["transaction_id"])  # extra safety within this batch
           )

# 4) Write to parent partitioned table (Postgres will route to partition/default)
(fact_df.write
       .mode("append")
       .jdbc(url=JDBC_URL, table="fact_sales", properties=JDBC_PROPS))

# 5) Advance watermark to the max event_ts we just loaded
#   Compute as a STRING inside Spark (avoid Python datetime conversion on Windows)
max_ts_row = (src_df
              .select(date_format(max_("event_ts"), "yyyy-MM-dd HH:mm:ss").alias("max_ts_s"))
              .first())
max_ts_s = max_ts_row["max_ts_s"] if max_ts_row and max_ts_row["max_ts_s"] else None

if max_ts_s is not None:
    upsert_sql = f"""
    INSERT INTO etl_state (pipeline, last_max_event_ts)
    VALUES ('{PIPELINE_NAME}', TIMESTAMP '{max_ts_s}')
    ON CONFLICT (pipeline)
    DO UPDATE SET last_max_event_ts = GREATEST(etl_state.last_max_event_ts, EXCLUDED.last_max_event_ts);
    """
    # Execute via JDBC using the "query" trick
    _ = (spark.read.format("jdbc")
         .option("url", JDBC_URL)
         .option("query", upsert_sql)
         .options(**JDBC_PROPS)
         .load())

print("Batch ETL completed.")
spark.stop()
