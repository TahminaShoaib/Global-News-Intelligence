import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

print("=" * 60)
print("APACHE SPARK ENVIRONMENT TEST")
print("=" * 60)

spark = (
    SparkSession.builder
    .appName("GlobalNewsIntelligence_Test")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.default.parallelism", "2")
    .config("spark.ui.enabled", "false")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("\n[1] SPARK INFORMATION")
    print("Python version:", sys.version.split()[0])
    print("Spark version:", spark.version)
    print("Spark master:", spark.sparkContext.master)
    print("Application:", spark.sparkContext.appName)

    print("\n[2] CREATING TEST DATAFRAME")

    df = spark.range(100000).withColumn(
        "value", F.col("id") * 2
    )

    df.show(5)

    print("\n[3] TESTING DATAFRAME OPERATIONS")

    total_records = df.count()

    print("Total records:", total_records)

    assert total_records == 100000

    print("\n[4] TESTING STATISTICAL AGGREGATION")

    df.select(
        F.count("value").alias("count"),
        F.mean("value").alias("mean"),
        F.min("value").alias("minimum"),
        F.max("value").alias("maximum"),
        F.stddev("value").alias("std_dev")
    ).show()

    print("\n[5] TESTING SPARK SQL")

    df.createOrReplaceTempView("test_data")

    spark.sql("""
        SELECT COUNT(*) AS total_records,
               AVG(value) AS average_value
        FROM test_data
    """).show()

    print("\n[6] TESTING PYTHON WORKERS")

    result = spark.sparkContext.parallelize(
        [1, 2, 3, 4], 2
    ).map(lambda x: x ** 2).collect()

    assert result == [1, 4, 9, 16]

    print("Python worker output:", result)

    print("\n" + "=" * 60)
    print("SUCCESS: APACHE SPARK IS WORKING CORRECTLY")
    print("=" * 60)

finally:
    spark.stop()
