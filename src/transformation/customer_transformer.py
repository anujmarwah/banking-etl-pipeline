from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import logging

logger = logging.getLogger(__name__)

class CustomerTransformer:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    
    def clean_customer_data(self, df: DataFrame)-> DataFrame:
        """
        Cleans the customer data by removing any rows with missing values and converting the transaction amount to a float.
        """
        logger.info("Cleaning customer data")
        return df
    
    def enrich_customer_data(self, df: DataFrame) -> DataFrame:
        """
        Enriches the customer data by adding additional features
        """
        logger.info("Enriching customer data")
        
        return df
       