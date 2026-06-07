# ZADANIE 1
from pyspark.sql import SparkSession
import pyspark

spark = SparkSession.builder \
    .appName("LAB11_StructuredStreaming") \
    .master("local[*]") \
    .getOrCreate()

print("Wersja Spark:", spark.version)
print("Wersja PySpark:", pyspark.__version__)




# ZADANIE 2
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_timestamp, trim, lower

schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True),
])

df = spark.readStream \
    .schema(schema) \
    .option("header", True) \
    .csv("data/input_stream")

clean_df = df \
    .withColumn("event_time", to_timestamp(col("event_time"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("user_id", trim(col("user_id"))) \
    .withColumn("category", lower(trim(col("category")))) \
    .withColumn("status", lower(trim(col("status")))) \
    .filter(col("event_time").isNotNull()) \
    .filter(col("amount").isNotNull())

print("Czy data frame jest strumieniowy?", clean_df.isStreaming)

print("Schemat danych:")
clean_df.printSchema()




# ZADANIE 3

from pyspark.sql.functions import when

paid_df = clean_df \
    .filter(col("status") == "paid") \
    .withColumn(
        "amount_level",
        when(col("amount") >= 100, "high").otherwise("normal")
    )

from pyspark.sql.functions import count, sum as spark_sum

summary_df = paid_df \
    .groupBy("category") \
    .agg(
        count("*").alias("events_count"),
        spark_sum("amount").alias("total_amount")
    )

# query = summary_df.writeStream \
#     .format("console") \
#     .outputMode("complete") \
#     .option("truncate", False) \
#     .start()
#
# query.awaitTermination()




# ZADANIE 4

from pyspark.sql.functions import window

window_summary_df = paid_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window(col("event_time"), "10 minutes"),
        col("category")
    ) \
    .agg(
        count("*").alias("events_count"),
        spark_sum("amount").alias("total_amount")
    )

# window_query = window_summary_df.writeStream \
#     .format("console") \
#     .outputMode("complete") \
#     .option("truncate", False) \
#     .start()
#
# window_query.awaitTermination()





# ZADANIE 5

# file_query = window_summary_df.writeStream \
#     .format("parquet") \
#     .outputMode("append") \
#     .option("path", "data/output_stream") \
#     .option("checkpointLocation", "checkpoints/lab11") \
#     .start()
#
# file_query.awaitTermination()




# Odczytanie zapisanych wyników jako dataframe batch
saved_results_df = spark.read.parquet("data/output_stream")
print("Wyniki zapisane w plikach Parquet:")
saved_results_df.show(truncate=False)
print("Schemat zapisanych wyników:")
saved_results_df.printSchema()
