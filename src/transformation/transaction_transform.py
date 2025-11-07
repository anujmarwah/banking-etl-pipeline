from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import logging

logger = logging.getLogger(__name__)

class TransactionTransformer:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    
    def clean_transaction_data(self, df: DataFrame)-> DataFrame:
        """
        Cleans the transaction data by removing any rows with missing values and converting the transaction amount to a float.
        """
        logger.info("Cleaning transaction data")
        df = df.withColumn("transaction_date",to_timestamp(col("transaction_date"),"yyyy-MM-dd HH:mm:ss"))
        df = df.na.fill("Unknown",subset=["merchant_name", "merchant_category", "description"])
        df = df.filter(~((col("transaction_type") == "deposit") &(col("amount") < 0)))
        df = df.withColumn("transaction_type", 
                           when(col("transaction_type").isin("deposit", "DEPOSIT", "Deposit"), "deposit")
                          .when(col("transaction_type").isin("withdrawal", "WITHDRAWAL", "Withdrawal"), "withdrawal")
                          .when(col("transaction_type").isin("transfer", "TRANSFER", "Transfer"), "transfer")
                          .when(col("transaction_type").isin("payment", "PAYMENT", "Payment"), "payment")
                          .otherwise(col("transaction_type")))    
        return df
    
    def enrich_transaction_data(self, df: DataFrame) -> DataFrame:
        """
        Enriches the transaction data by adding additional features
        """
        logger.info("Enriching transaction data")
        df = df.withColumn("transaction_year", year(col("transaction_date")))
        df = df.withColumn("transaction_month", month(col("transaction_date")))
        df = df.withColumn("transaction_day", dayofmonth(col("transaction_date")))
        df = df.withColumn("transaction_hour", hour(col("transaction_date")))
        df = df.withColumn("transaction_day_of_week", dayofweek(col("transaction_date")))

        df = df.withColumn("is_weekend", when(col("transaction_day_of_week").isin(1, 7), True).otherwise(False))
        df = df.withColumn("amount_usd", 
                           when(col("currency") == "USD", col("amount"))
                          .when(col("currency") == "EUR",col("amount") * 1.1)
                          .when(col("currency") == "GBP",col("amount") * 1.3)
                          .otherwise(col("amount")))
        df = df.withColumn("transaction_category",
                          when(col("merchant_category").isin("grocery", "supermarket"), "Groceries")
                          .when(col("merchant_category").isin("restaurant", "fast food"), "Dining")
                          .when(col("merchant_category").isin("gas", "fuel"), "Transportation")
                          .when(col("merchant_category").isin("utility", "electricity", "water"), "Utilities")
                          .otherwise("Other"))
        
        return df
    
    def calculate_transaction_metrics(self, df: DataFrame)-> DataFrame:
        """
        Calculates transaction metrics such as total transaction amount, average transaction amount, and number of transactions per day.
        """
        logger.info("Calculating transaction metrics")
        window_spec=Window.partitionBy("account_id").orderBy("transaction_date")
        df = df.withColumn("amount_signed", 
                          when(col("transaction_type").isin("deposit", "transfer_in"), col("amount_usd"))
                          .otherwise(-col("amount_usd")))
        df = df.withColumn("running_balance", sum("amount_signed").over(window_spec))
        df = df.withColumn("prev_transaction_date", lag("transaction_date",1).over(window_spec))
        df = df.withColumn("days_since_last_transaction", when(col("prev_transaction_date").isNull(), 0)
                                                         .otherwise(datediff(col("transaction_date"), col("prev_transaction_date"))))
        
        # Calculate transaction frequency metrics
        window_30d = Window.partitionBy("account_id")\
                           .orderBy("transaction_date")\
                           .rangeBetween(-30 * 86400, 0)  # 30 days in seconds
        
        df = df.withColumn("transaction_count_30d", count("transaction_id").over(window_30d))
        df = df.withColumn("total_spend_30d", 
                          sum(when(col("transaction_type").isin("withdrawal", "payment"), col("amount_usd"))
                             .otherwise(0)).over(window_30d))
        
        return df
    
    def detect_anomalies(self, df: DataFrame)-> DataFrame:
        logger.info("Detecting anomalies")
        account_stats=df.groupBy("account_id").agg(
            avg("amount_usd").alias("amount_avg"),
            stddev("amount_usd").alias("amount_stddev"),
            max("amount_usd").alias("amount_max")
        )
        df=df.join(account_stats, on="account_id",how="left")
        df=df.withColumn("is_large_transaction", 
                         (col("amount_usd")>(col("amount_avg") + 3*col("amount_stddev"))) & (col("amount_usd")> 1000))
        df=df.withColumn("is_unusual_location", 
                         col("is_international") & ~col("location").isin("Canada", "Mexico", "United Kingdom", "France", "Germany"))
        
        df = df.withColumn("is_high_frequency", 
                          col("transaction_count_30d") > 100)
        
        df = df.withColumn("potential_fraud", 
                          col("is_large_transaction") | 
                          col("is_unusual_location") |
                          (col("days_since_last_transaction") < 0.01))  # Multiple transactions in seconds
        
        return df       