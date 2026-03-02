from pyspark.sql import SparkSession
from loaders.tweetsloader import TweetsLoader
from cleaners.tweetscleaner import TweetsCleaner
from analysers.tweetssearch import TweetsSearch
from analysers.tweetsanalyzer import TweetsAnalyzer
from pyspark.sql.functions import desc

if __name__ == "__main__":
  spark = SparkSession.builder.appName("TweetsLoader").getOrCreate()
  
  # try:

  # ładowanie i czyszczenie tweetów
  tweetsDF = TweetsLoader(spark).loadAllTweets().cache()
  cleanedTweetsDF = TweetsCleaner(spark).cleanAllTweets(tweetsDF)

  # wyszukiwanie tweetów
  search = TweetsSearch(spark)
  trumpTweetsDF = cleanedTweetsDF\
    .transform(lambda df: search.searchByKeyWord("Trump", df))\
    .transform(lambda df: search.onlyInLocation("United States", df))

  # analiza tweetów
  sourceCount = TweetsAnalyzer(spark).calculateSourceFrequency(trumpTweetsDF)
  sourceCount\
    .orderBy(desc("count"))\
    .show(n = int(sourceCount.count()), truncate = False)

  # aktywność użytkowników
  topAuthors = TweetsAnalyzer(spark).calculateTopAuthors(cleanedTweetsDF, topN = 20)
  topAuthors.show(n = int(topAuthors.count()), truncate = False)

  # top 10 użytkowników z największą aktywnością w zależności od wieku konta
  userAgeVsActivity = TweetsAnalyzer(spark).calculateUserAgeVsActivity(cleanedTweetsDF)
  userAgeVsActivity\
    .orderBy(desc("avg_account_age_days"))\
    .show(n = 10, truncate = False)
      
  # top 10 użytkowników z największą liczbą tweetów
  userTweetsCountVsActivity = TweetsAnalyzer(spark).calculateUserAgeVsActivity(cleanedTweetsDF)
  userTweetsCountVsActivity\
    .orderBy(desc("tweets_count"))\
    .show(n = 10, truncate = False)

    # print("Loading tweets...")

    # grammysTweets = TweetsLoader(spark).loadGrammysTweets()
    # grammysTweets.show()
    # print(f"Number of rows: {grammysTweets.count()}")
    # grammysTweets.printSchema()

    # financialsTweets = TweetsLoader(spark).loadFinancialsTweets()
    # financialsTweets.show()
    # print(f"Number of rows: {financialsTweets.count()}")
    # financialsTweets.printSchema()

    # covid19Tweets = TweetsLoader(spark).loadCovid19Tweets()
    # covid19Tweets.show()
    # print(f"Number of rows: {covid19Tweets.count()}")
    # covid19Tweets.printSchema()

    # print("Tweets loaded successfully")

  # except Exception as e:
  #   print(f"Error loading tweets: {e}")

  # finally:
  spark.stop()