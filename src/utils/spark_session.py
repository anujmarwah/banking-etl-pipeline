from pyspark.sql import SparkSession
from pyspark.sql.types import *
import os

def create_spark_session(app_name="Banking_ETL_Pipeline"):

    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return SparkSession.builder.getOrCreate()
    
    return (SparkSession.builder
            .appName(app_name)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            .config("spark.sql.legacy.parquet.datetimeRebaseModeInWrite", "LEGACY")
            .config("spark.sql.warehouse.dir", "s3://your-data-lake-bucket/warehouse")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider", 
                   "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
            .config("spark.hadoop.fs.s3a.connection.maximum", "100")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.shuffle.partitions", "200")
            .config("spark.default.parallelism", "200")
            .enableHiveSupport()
            .getOrCreate())


  spark = SparkSession.builder.appName(app_name).getOrCreate()")