
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    LongType,
    ArrayType,
)


parser = argparse.ArgumentParser()

parser.add_argument(
    "--bootstrap-servers",
    default="broker:19092"
)
parser.add_argument(
    "--input-topic",
    default="seismic_ingestion"
)
parser.add_argument(
    "--output-topic",
    default="seismic_raw_spark_test"
)
parser.add_argument(
    "--checkpoint",
    default="/tmp/eews-spark-checkpoints/ingestion"
)
parser.add_argument(
    "--partitions",
    type=int,
    default=3
)
parser.add_argument(
    "--trigger-seconds",
    type=int,
    default=2
)

parser.add_argument(
    "--starting-offsets",
    choices=["earliest", "latest"],
    default="earliest"
)

args = parser.parse_args()


# 1. Initialize Spark

spark = (
    SparkSession.builder
    .appName("EEWS-Distributed-Streaming")
    .config(
        "spark.sql.shuffle.partitions",
        str(args.partitions)
    )
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 2. Define seismic data schema

schema = StructType([
    StructField("schema_version", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_id", StringType(), True),
    StructField("run_id", StringType(), True),
    StructField("sequence", LongType(), True),
    StructField("timestamp", StringType(), True),
    StructField("station_id", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("sampling_rate", DoubleType(), True),
    StructField("channel", StringType(), True),
    StructField("data_source", StringType(), True),
    StructField("signal_type", StringType(), True),
    StructField("amplitude", DoubleType(), True),
    StructField(
        "waveform",
        ArrayType(DoubleType()),
        True
    ),
    StructField("sample_count", IntegerType(), True),
    StructField("window_seconds", DoubleType(), True),
    StructField("amplitude_unit", StringType(), True),
    StructField("network", StringType(), True),
    StructField("station", StringType(), True),
    StructField("location", StringType(), True),
    StructField("ingestion_mode", StringType(), True),
    StructField("waveform_start_time", StringType(), True),
    StructField("waveform_end_time", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_event_id", StringType(), True),
    StructField("source_run_id", StringType(), True),
    # REAL-2026 historical replay metadata
    StructField("dataset_name", StringType(), True),
    StructField("source_mode", StringType(), True),
    StructField("earthquake_id", StringType(), True),
    StructField("source_request_id", StringType(), True),
    StructField("window_id", StringType(), True),
    StructField("nslc", StringType(), True),
    StructField("source_sha256", StringType(), True),
    StructField("metadata_file", StringType(), True),
    StructField("workload", StringType(), True),
    StructField("replay_mode", StringType(), True),
    StructField("replay_cycle", LongType(), True),
    StructField("replay_seed", LongType(), True),
])


# 3. Read Kafka stream

raw_stream = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        args.bootstrap_servers
    )
    .option("subscribe", args.input_topic)
    .option("startingOffsets", args.starting_offsets)
    .option("failOnDataLoss", "true")
    .load()
)


# 4. Parse JSON

parsed_stream = (
    raw_stream
    .select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data")
    )
    .select("data.*")
)


# 5. Validate and normalize

def finite_number(column):
    return (
        column.isNotNull()
        & (~F.isnan(column))
        & (F.abs(column) < F.lit(float("inf")))
    )


normalized_stream = (
    parsed_stream
    .withColumn(
        "station_id",
        F.upper(F.trim(F.col("station_id")))
    )
    .withColumn(
        "event_id",
        F.trim(F.col("event_id"))
    )
    .withColumn(
        "schema_version",
        F.coalesce(
            F.col("schema_version"),
            F.lit("1.0")
        )
    )
    .withColumn(
        "event_type",
        F.lit("seismic.raw")
    )
)

valid_stream = normalized_stream.filter(
    F.col("event_id").isNotNull()
    & (F.length("event_id") > 0)
    & F.col("station_id").isNotNull()
    & (F.length("station_id") > 0)
    & F.col("timestamp").isNotNull()
    & F.to_timestamp("timestamp").isNotNull()
    & finite_number(F.col("amplitude"))
    & (F.col("amplitude") >= 0)
    & finite_number(F.col("sampling_rate"))
    & (F.col("sampling_rate") > 0)
    & (
        F.col("waveform").isNull()
        | (
            (F.size("waveform") > 0)
            & F.col("sample_count").isNotNull()
            & (
                F.size("waveform")
                == F.col("sample_count")
            )
            & F.forall(
                "waveform",
                lambda x: finite_number(x)
            )
        )
    )
)


# 6. Distributed partitioning

distributed_stream = (
    valid_stream
    .repartition(
        args.partitions,
        F.col("station_id")
    )
    .withColumn(
        "spark_processed_at",
        F.date_format(
            F.current_timestamp(),
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
        )
    )
)


# 7. Prepare Kafka output

output_stream = distributed_stream.select(
    F.col("station_id").cast("string").alias("key"),
    F.to_json(
        F.struct(
            *distributed_stream.columns
        )
    ).alias("value")
)


# 8. Start streaming query

print("\n===== EEWS DISTRIBUTED STREAMING =====")
print(f"Spark version: {spark.version}")
print(f"Master: {spark.sparkContext.master}")
print(f"Kafka: {args.bootstrap_servers}")
print(f"Input topic: {args.input_topic}")
print(f"Output topic: {args.output_topic}")
print(f"Partitions: {args.partitions}")
print(f"Checkpoint: {args.checkpoint}")
print(f"Trigger: {args.trigger_seconds} seconds")

query = (
    output_stream.writeStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        args.bootstrap_servers
    )
    .option("topic", args.output_topic)
    .option("checkpointLocation", args.checkpoint)
    .outputMode("append")
    .trigger(
        processingTime=f"{args.trigger_seconds} seconds"
    )
    .start()
)

print(f"Query ID: {query.id}")
print("STREAMING JOB STARTED", flush=True)

try:
    query.awaitTermination()

except KeyboardInterrupt:
    print("\nStopping streaming job...")

finally:
    if query.isActive:
        query.stop()

    spark.stop()
