
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum

spark = (
    SparkSession.builder
    .appName("EEWS-Spark-Cluster-Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    df = spark.range(1, 100001, numPartitions=2)

    count = df.count()
    total = df.agg(spark_sum("id")).first()[0]

    print("\n===== SPARK CLUSTER TEST =====")
    print(f"Spark version: {spark.version}")
    print(f"Master: {spark.sparkContext.master}")
    print(f"Partitions: {df.rdd.getNumPartitions()}")
    print(f"Record count: {count}")
    print(f"Sum: {total}")

    assert spark.sparkContext.master == "spark://spark-master:7077"
    assert count == 100000
    assert total == 5000050000

    print("TEST RESULT: PASS")

finally:
    spark.stop()
