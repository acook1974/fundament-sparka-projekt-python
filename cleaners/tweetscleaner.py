from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import regexp_replace, split, col

class TweetsCleaner:
  def __init__(self, spark: SparkSession):
    self.spark = spark

  def cleanAllTweets(self, tweets: DataFrame) -> DataFrame:
    """
    Czyści i przygotowuje dane tweetów:
    - usuwa nawiasy kwadratowe i apostrofy z kolumny 'hashtags' i rozbija je na listę,
    - konwertuje kolumny dat ('date', 'user_created') na typ Date,
    - konwertuje kolumny liczbowe użytkownika na typ Long.
    """
    return tweets\
        .withColumn("hashtags", regexp_replace(col("hashtags"), "['\\[\\]]", ""))\
        .withColumn("hashtags", split(col("hashtags"), ","))\
        .withColumn("date", col("date").cast("date"))\
        .withColumn("user_created", col("user_created").cast("date"))\
        .withColumn("user_followers", col("user_followers").cast("long"))\
        .withColumn("user_friends", col("user_friends").cast("long"))\
        .withColumn("user_favourites", col("user_favourites").cast("long"))
