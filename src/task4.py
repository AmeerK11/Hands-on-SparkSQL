from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum
import os

spark = SparkSession.builder.appName("Task4_TopVerifiedUsers").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Read both datasets
posts_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("input/posts.csv")
users_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("input/users.csv")

# Filter only verified users
verified_users = users_df.filter(col("Verified") == True)

# Join with posts
joined_df = posts_df.join(verified_users, "UserID")

# Calculate total engagement (likes + retweets) per user
top_verified = joined_df.groupBy("UserID", "Username", "Country", "AgeGroup").agg(
    spark_sum("Likes").alias("TotalLikes"),
    spark_sum("Retweets").alias("TotalRetweets"),
    (spark_sum("Likes") + spark_sum("Retweets")).alias("TotalEngagement")
).orderBy(col("TotalEngagement").desc())

top_verified.show(10)

# Save using pandas to avoid Windows Hadoop issues
os.makedirs("outputs", exist_ok=True)
top_verified.toPandas().to_csv("outputs/top_verified_users.csv", index=False)

print("✅ Task 4 complete: top_verified_users.csv saved to outputs/")
spark.stop()