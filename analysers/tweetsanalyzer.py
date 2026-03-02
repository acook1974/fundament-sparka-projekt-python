from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import explode_outer, col, desc, count, first, lit, datediff, avg, min, max

class TweetsAnalyzerConstants:
  HASHTAG_COLUMN = "hashtags"
  IS_RETWEET_COLUMN = "is_retweet"
  SOURCE_COLUMN = "source"
  USER_FAVOURITES_COLUMN = "user_favourites"
  USER_NAME_COLUMN = "user_name"
  USER_LOCATION_COLUMN = "user_location"
  USER_FOLLOWERS_COLUMN = "user_followers"
  USER_FRIENDS_COLUMN = "user_friends"
  USER_CREATED_COLUMN = "user_created"
  TWEET_DATE_COLUMN = "date"

class TweetsAnalyzer:
  def __init__(self, spark: SparkSession):
    """Inicjalizuje analizator z daną sesją Spark."""
    self.spark = spark

  def calculateHashtagsFrequency(self, tweets: DataFrame) -> DataFrame:
    """
    Oblicza częstość występowania hashtagów: rozwija listę hashtagów,
    grupuje po hashtagu i zlicza wystąpienia, wynik posortowany malejąco.
    """
    return tweets\
      .withColumn(TweetsAnalyzerConstants.HASHTAG_COLUMN, explode_outer(col(TweetsAnalyzerConstants.HASHTAG_COLUMN)))\
      .groupBy(TweetsAnalyzerConstants.HASHTAG_COLUMN)\
      .count()\
      .orderBy(desc("count"))

  def calculateIsRetweetCount(self, tweets: DataFrame) -> DataFrame:
    """Zlicza liczbę tweetów oryginalnych i retweetów (grupuje po kolumnie is_retweet)."""
    return tweets\
      .groupBy(TweetsAnalyzerConstants.IS_RETWEET_COLUMN)\
      .count()

  def calculateSourceFrequency(self, tweets: DataFrame) -> DataFrame:
    """Oblicza częstość źródeł tweetów (np. aplikacji/klientów), grupując po kolumnie source."""
    return tweets\
      .groupBy(TweetsAnalyzerConstants.SOURCE_COLUMN)\
      .count()

  def calculateAvgUserFollowersPerLocation(self, tweets: DataFrame) -> DataFrame:
    """
    Oblicza średnią liczbę obserwujących użytkowników wg lokalizacji:
    usuwa duplikaty użytkowników i grupuje po user_location, zwraca średnią z user_followers.
    """
    return tweets\
      .select(TweetsAnalyzerConstants.USER_NAME_COLUMN, TweetsAnalyzerConstants.USER_FOLLOWERS_COLUMN, TweetsAnalyzerConstants.USER_LOCATION_COLUMN)\
      .filter(col(TweetsAnalyzerConstants.USER_NAME_COLUMN).isNotNull)\
      .filter(col(TweetsAnalyzerConstants.USER_LOCATION_COLUMN).isNotNull)\
      .dropDuplicates(TweetsAnalyzerConstants.USER_NAME_COLUMN)\
      .groupBy(TweetsAnalyzerConstants.USER_LOCATION_COLUMN)\
      .avg(TweetsAnalyzerConstants.USER_FOLLOWERS_COLUMN)\
      .alias("avg")

  def calculateTopAuthors(self, tweets: DataFrame, topN: int = 20) -> DataFrame:
    """
    Zwraca top N autorów według liczby tweetów, z agregatami:
    liczba tweetów, followers, friends, favourites, lokalizacja; wynik posortowany malejąco po liczbie tweetów.
    """
    return tweets\
      .filter(col(TweetsAnalyzerConstants.USER_NAME_COLUMN).isNotNull())\
      .groupBy(col(TweetsAnalyzerConstants.USER_NAME_COLUMN))\
      .agg(
        count(lit(1)).alias("tweets_count"),
        first(TweetsAnalyzerConstants.USER_FOLLOWERS_COLUMN, ignorenulls = True).alias(TweetsAnalyzerConstants.USER_FOLLOWERS_COLUMN),
        first(TweetsAnalyzerConstants.USER_FRIENDS_COLUMN, ignorenulls = True).alias(TweetsAnalyzerConstants.USER_FRIENDS_COLUMN),
        first(TweetsAnalyzerConstants.USER_FAVOURITES_COLUMN, ignorenulls = True).alias(TweetsAnalyzerConstants.USER_FAVOURITES_COLUMN),
        first(TweetsAnalyzerConstants.USER_LOCATION_COLUMN, ignorenulls = True).alias(TweetsAnalyzerConstants.USER_LOCATION_COLUMN)
      )\
      .orderBy(desc("tweets_count"))\
      .limit(topN)

  def calculateUserAgeVsActivity(self, tweets: DataFrame) -> DataFrame:
    """
    Analizuje wiek konta vs aktywność: dla każdego użytkownika liczy liczbę tweetów
    oraz statystyki wieku konta w dniach (średnia, min, max) w momencie tweetowania.
    """
    return tweets\
      .filter(col(TweetsAnalyzerConstants.USER_NAME_COLUMN).isNotNull())\
      .filter(col(TweetsAnalyzerConstants.USER_CREATED_COLUMN).isNotNull())\
      .filter(col(TweetsAnalyzerConstants.TWEET_DATE_COLUMN).isNotNull())\
      .withColumn("account_age_days", datediff(col(TweetsAnalyzerConstants.TWEET_DATE_COLUMN), col(TweetsAnalyzerConstants.USER_CREATED_COLUMN)))\
      .groupBy(TweetsAnalyzerConstants.USER_NAME_COLUMN)\
      .agg(
          count(lit(1)).alias("tweets_count"),
          avg(col("account_age_days")).alias("avg_account_age_days"),
          min(col("account_age_days")).alias("min_account_age_days"),
          max(col("account_age_days")).alias("max_account_age_days")
      )
