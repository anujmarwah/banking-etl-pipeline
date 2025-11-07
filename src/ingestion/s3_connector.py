from pyspark.sql import SparkSession,DataFrame
from pyspark.sql.functions import *
import logging

logger=logging.getLogger(__name__)

class S3Connector:
  def __init__(self,spark:SparkSession,bucket_name: str):
      """
        Constructor for S3Connector class
        Parameters:
        spark: SparkSession object
        bucket_name: Name of the S3 bucket
      """
      self.spark=spark
      self.bucket_name=bucket_name
      
  def read_csv(self,file_path:str,header: bool=True,infer_schema=True) -> DataFrame:
    """
      Reads a CSV file from S3(self,parquet_file_path:str) -> DataFrame:
    """
    try:
      logger.info(f"Reading CSV file from {full_path}")
      return self.spark.read.option("header",header).option("inferSchema",infer_schema).csv(f"s3a://{self.bucket_name}/{file_path}")
    except Exception as e:
      logger.error(f"Error reading CSV file from {full_path}: {e}")
      raise e
  
  def read_parquet(self,file_path:str)-> DataFrame::
      """
        Reads a Parquet file from S3
        Parameters:
        file_path: Path to the Parquet file in S3
        Returns:
        DataFrame: Spark DataFrame containing the data from the Parquet file
      """
      try:
        logger.info(f"Reading Parquet file from {file_path}")
        return self.spark.read.parquet(f"s3a://{self.bucket_name}/{file_path}")
      except Exception as e:
        logger.error(f"Error reading Parquet file from {file_path}: {e}")
        raise e

  def read_delta(self,file_path:str)-> DataFrame:
      """
        Reads a Delta table from S3
        Parameters:
        file_path: Path to the Delta table in S3
        Returns:
        DataFrame: Spark DataFrame containing the data from the Delta table
      """
      try:
        logger.info(f"Reading Delta table from {file_path}")
        return self.spark.read.format("delta").load(f"s3a://{self.bucket_name}/{file_path}")
      except Exception as e:
        logger.error(f"Error reading Delta table from {file_path}: {e}")
        raise e