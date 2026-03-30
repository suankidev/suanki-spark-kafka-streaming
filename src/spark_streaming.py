import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders-events")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "OrdersEventStreaming")
SPARK_CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints/orders-events"
)


def main() -> None:
    spark = SparkSession.builder.appName(SPARK_APP_NAME).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("payment_method", StringType(), True),
            StructField("status", StringType(), True),
            StructField("event_time", StringType(), True),
        ]
    )

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df.select(
            col("partition"),
            col("offset"),
            from_json(col("value").cast("string"), schema).alias("data"),
        )
        .select("partition", "offset", "data.*")
        .withColumn("event_time", to_timestamp(col("event_time")))
    )

    query = (
        parsed_df.writeStream.outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", SPARK_CHECKPOINT_DIR)
        .start()
    )

    print(
        f"Spark streaming job started for topic '{KAFKA_TOPIC}' via "
        f"{KAFKA_BOOTSTRAP_SERVERS}."
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
