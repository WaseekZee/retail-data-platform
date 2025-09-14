from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, coalesce, lit
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("RetailSalesStream")
    .config(
        "spark.jars.packages",
        ",".join([
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0",
            "org.postgresql:postgresql:42.7.3",
        ])
    )
    # (helpful on Windows)
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.blockManager.port", "0")
    .getOrCreate()
)

schema = StructType([
    StructField("event_time", StringType()),
    StructField("store_id", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("unit_price", DoubleType()),
    StructField("quantity", IntegerType()),
    StructField("currency", StringType()),
    StructField("transaction_id", StringType()),
    StructField("channel", StringType()),
    StructField("total_amount", DoubleType()),
])

sales_stream = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "sales")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
)

sales_df = (
    sales_stream.selectExpr("CAST(value AS STRING) AS value")
        .select(from_json(col("value"), schema).alias("data"))
        .select("data.*")
)

# Parse event_time string -> proper timestamp (handles with/without millis, with Z)
event_time_ts = coalesce(
    to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
    to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ssX")
)

typed_df = (
    sales_df
        .withColumn("event_time_ts", event_time_ts)
        .withColumn("event_ts", event_time_ts)  # keep same parsed timestamp as processed ts
)

filtered_sales = typed_df.filter(col("total_amount") > 20)

# Select columns with correct types & names that match the Postgres table
df_to_write = filtered_sales.select(
    col("event_time_ts").alias("event_time"),   # << now TIMESTAMP, not string
    "store_id",
    "product_id",
    "product_name",
    "unit_price",
    "quantity",
    "currency",
    "transaction_id",
    "channel",
    "total_amount",
    col("event_ts")                              # also TIMESTAMP
)

jdbc_url = "jdbc:postgresql://localhost:5432/retail_dw"
jdbc_props = {"user": "retail", "password": "retailpwd", "driver": "org.postgresql.Driver"}

def write_to_pg(batch_df, epoch_id: int):
    (batch_df
        .dropDuplicates(["transaction_id"])
        .write
        .mode("append")
        .jdbc(url=jdbc_url, table="sales_stream", properties=jdbc_props))

query = (
    df_to_write.writeStream
        .foreachBatch(write_to_pg)
        .outputMode("append")
        .option("checkpointLocation", "./checkpoints/sales_to_pg")
        .trigger(processingTime="5 seconds")
        .start()
)

query.awaitTermination()
