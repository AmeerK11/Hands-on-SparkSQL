from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round, when, avg
import os

spark = SparkSession.builder.appName("Task3_SentimentEngagement").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Read posts
posts_df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("input/posts.csv")

# Categorize sentiment score into labels
posts_df = posts_df.withColumn(
    "SentimentCategory",
    when(col("SentimentScore") >= 0.3, "Positive")
    .when(col("SentimentScore") <= -0.3, "Negative")
    .otherwise("Neutral")
)

# Calculate average likes and retweets per sentiment category
sentiment_engagement = posts_df.groupBy("SentimentCategory").agg(
    round(avg("Likes"), 2).alias("AvgLikes"),
    round(avg("Retweets"), 2).alias("AvgRetweets"),
    round(avg("SentimentScore"), 2).alias("AvgSentimentScore")
).orderBy("SentimentCategory")

sentiment_engagement.show()

# Save using pandas to avoid Windows Hadoop issues
os.makedirs("outputs", exist_ok=True)
sentiment_engagement.toPandas().to_csv("outputs/sentiment_engagement.csv", index=False)

print("✅ Task 3 complete: sentiment_engagement.csv saved to outputs/")
spark.stop()