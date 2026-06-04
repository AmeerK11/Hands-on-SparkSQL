from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, count, trim
import os

spark = SparkSession.builder.appName("Task1_HashtagTrends").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Read posts
posts_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("input/posts.csv")

# Explode hashtags into individual rows and count occurrences
hashtag_df = posts_df.select(explode(split(col("Hashtags"), ",")).alias("Hashtag"))
hashtag_df = hashtag_df.withColumn("Hashtag", trim(col("Hashtag")))

hashtag_trends = hashtag_df.groupBy("Hashtag").agg(count("*").alias("Count")).orderBy(col("Count").desc())

hashtag_trends.show(10)

# Save using pandas to avoid Windows Hadoop issues
os.makedirs("outputs", exist_ok=True)
hashtag_trends.toPandas().to_csv(r"C:\Users\Ameer\Hands-on-SparkSQL\outputs\hashtag_trends.csv", index=False)
print("✅ Task 1 complete: hashtag_trends.csv saved to outputs/")
spark.stop()