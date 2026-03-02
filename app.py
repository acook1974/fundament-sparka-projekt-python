from pyspark.sql import SparkSession
from loaders.tweetsloader import TweetsLoader

if __name__ == "__main__":
  spark = SparkSession.builder.appName("TweetsLoader").getOrCreate()
  
  try:
    print("Loading tweets...")

    grammysTweets = TweetsLoader(spark).loadGrammysTweets()
    grammysTweets.show()
    print(f"Number of rows: {grammysTweets.count()}")
    grammysTweets.printSchema()

    financialsTweets = TweetsLoader(spark).loadFinancialsTweets()
    financialsTweets.show()
    print(f"Number of rows: {financialsTweets.count()}")
    financialsTweets.printSchema()

    covid19Tweets = TweetsLoader(spark).loadCovid19Tweets()
    covid19Tweets.show()
    print(f"Number of rows: {covid19Tweets.count()}")
    covid19Tweets.printSchema()

    print("Tweets loaded successfully")

  except Exception as e:
    print(f"Error loading tweets: {e}")

  finally:
    spark.stop()