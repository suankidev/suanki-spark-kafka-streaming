import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "test-topic")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "KafkaSparkStreaming")
SPARK_CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints/test-topic"
)


def main() -> None:
    spark = SparkSession.builder.appName(SPARK_APP_NAME).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("message", StringType(), True),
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

    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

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
