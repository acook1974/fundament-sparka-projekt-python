from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import lit

class TweetsLoaderConstants:
  GRAMMYS_TWEETS_PATH = "data/GRAMMYs_tweets.csv"
  FINANCIALS_TWEETS_PATH = "data/financial.csv"
  COVID19_TWEETS_PATH = "data/covid19_tweets.csv"
  CATEGORY_GRAMMYS = "GRAMMYS"
  CATEGORY_FINANCIALS = "Financials"
  CATEGORY_COVID19 = "Covid19"

class TweetsLoader:
  def __init__(self, spark: SparkSession):
    self.spark = spark

  def loadAllTweets(self) -> DataFrame:
    grammysTweets = self.loadGrammysTweets()
    financialsTweets = self.loadFinancialsTweets()
    covid19Tweets = self.loadCovid19Tweets()

    return grammysTweets\
      .unionByName(financialsTweets, allowMissingColumns = True)\
      .unionByName(covid19Tweets, allowMissingColumns = True)
  
  def loadGrammysTweets(self) -> DataFrame:
    return self.spark.read\
        .option("header", "true")\
        .csv(TweetsLoaderConstants.GRAMMYS_TWEETS_PATH)\
        .withColumn("category", lit(TweetsLoaderConstants.CATEGORY_GRAMMYS))\
        .na.drop()
  
  def loadFinancialsTweets(self) -> DataFrame:
    return self.spark.read\
        .option("header", "true")\
        .csv(TweetsLoaderConstants.FINANCIALS_TWEETS_PATH)\
        .withColumn("category", lit(TweetsLoaderConstants.CATEGORY_FINANCIALS))\
        .na.drop()

  def loadCovid19Tweets(self) -> DataFrame:
    return self.spark.read\
        .option("header", "true")\
        .csv(TweetsLoaderConstants.COVID19_TWEETS_PATH)\
        .withColumn("category", lit(TweetsLoaderConstants.CATEGORY_COVID19))\
        .na.drop()
