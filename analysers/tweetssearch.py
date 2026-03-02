from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import col, array_intersect, split, lit, size, isnull

class TweetsSearchConstants:
  TEXT_COLUMN = "text"
  USER_LOCATION_COLUMN = "user_location"

class TweetsSearch:
  def __init__(self, spark: SparkSession):
    self.spark = spark

  def searchByKeyWord(self, keyWord: str, tweets: DataFrame) -> DataFrame:
    """
    Wyszukuje tweety zawierające podane słowo kluczowe w kolumnie tekstowej.
    """
    return tweets\
        .filter(col(TweetsSearchConstants.TEXT_COLUMN).contains(keyWord))

  def searchByKeyWords(self, keyWords: list[str], tweets: DataFrame) -> DataFrame:
    """
    Wyszukuje tweety zawierające co najmniej jedno z podanych słów kluczowych:
    porównuje listę słów z tekstu tweeta z listą słów kluczowych.
    """
    return tweets\
        .withColumn("keyWordsResult", array_intersect(split(col(TweetsSearchConstants.TEXT_COLUMN), " "), split(lit(keyWords), ",")))\
        .filter(not (isnull(col("keyWordsResult")) or size(col("keyWordsResult")) == 0))\
        .drop("keyWordsResult")

  def onlyInLocation(self, location: str, tweets: DataFrame) -> DataFrame:
    """
    Filtruje tweety tak, aby pozostawić tylko te z wybranej lokalizacji użytkownika.
    """
    return tweets\
        .filter(col(TweetsSearchConstants.USER_LOCATION_COLUMN) == location)