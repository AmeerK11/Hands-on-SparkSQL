from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, round, col
import os

spark = SparkSession.builder.appName("Task2_EngagementByAge").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Read both datasets
posts_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("input/posts.csv")
users_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("input/users.csv")

# Join posts with users on UserID
joined_df = posts_df.join(users_df, "UserID")

# Group by AgeGroup and calculate average likes and retweets
engagement_by_age = joined_df.groupBy("AgeGroup").agg(
    round(avg("Likes"), 2).alias("AvgLikes"),
    round(avg("Retweets"), 2).alias("AvgRetweets")
).orderBy("AgeGroup")

engagement_by_age.show()

# Save using pandas to avoid Windows Hadoop issues
os.makedirs("outputs", exist_ok=True)
engagement_by_age.toPandas().to_csv("outputs/engagement_by_age.csv", index=False)

print("✅ Task 2 complete: engagement_by_age.csv saved to outputs/")
spark.stop()