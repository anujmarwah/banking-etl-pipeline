# src/transformation/data_quality.py

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *
from typing import Dict, List, Tuple
import logging

logger = logging.getLogger(__name__)

class DataQualityChecker:

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def check_nulls(self, df: DataFrame, required_columns: List[str]) -> Tuple[bool, Dict[str,int]]:
        logger.info(f"Checking null values for columns: {required_columns}")
        null_counts={}
        for column in required_columns:
            if column in df.columns:
                null_counts[column] = df.filter(col(column).isNull()).count()
            else:
                logger.warning(f"Column {column} not found in DataFrame.")
                null_counts[column] = "Column not found"
            
        has_nulls = any(isinstance(count,int) and count>0 for count in null_counts.values())
        if has_nulls:
            logger.warning(f"Null check failed. Null counts: {null_counts}")
            return False, null_counts
        else:
            logger.info(f"Null check passed.")
            return True, null_counts

    def check_duplicates(self, df: DataFrame, key_columns: List[str]) -> Tuple[bool):
        logger.info(f"Checking for duplicates based on key columns: {key_columns}")
        total_rows=df.count()
        distinct_rows=df.select(key_columns).distinct().count()
        duplicate_count=total_rows-distinct_rows
        has_duplicates=duplicate_count>0
        if has_duplicates:
        if total_rows != distinct_rows:
            logger.warning(f"Duplicate check failed. Found {duplicate_count} duplicates")
            return False, duplicate_count
        else:
            logger.info(f"Duplicate check passed.")
            return True, 0
        
    def check_data_ranges(self, df: DataFrame, range_checks: Dict[str, Tuple]) -> Tuple[bool, Dict[str, int]]:
        logger.info(f"Checking data ranges for columns: {list(range_checks.keys())}")
        out_of_range_counts = {}

        for column,(min_value,max_value) in range_checks.items():
            if column in df.columns:
                out_of_range_count = df.filter((col(column)<min_value) | (col(column)>max_value)).count()
                out_of_range_counts[column] = out_of_range_count
            else:
                logger.warning(f"Column {column} not found in DataFrame.")
                out_of_range_counts[column] = "Column not found"
            
        has_out_of_range = any(isinstance(count,int) and count>0 for count in out_of_range_counts.values())

        if has_out_of_range:
            logger.warning(f"Data range check failed. Out of range counts: {out_of_range_counts}")
            return False, out_of_range_counts
        else:
            logger.info(f"Data range check passed.")
            return True, out_of_range_counts
            
    def check_referential_integrity(self, df: DataFrame, ref_df: DataFrame, 
                                   fk_column: str, pk_column: str) -> Tuple[bool, int]:
        logger.info(f"Checking referential integrity for foreign key column: {fk_column}")
        fk_values = df.select(fk_column).distinct()
        pk_values = ref_df.select(pk_column).distinct()
        orphaned_records = fk_values.join(pk_values, fk_values[fk_column] == pk_values[pk_column], "left_anti")
        orphaned_count = orphaned_records.count()

        if orphaned_count > 0:
            logger.warning(f"Referential integrity check failed. Found {orphaned_count} orphaned records.")
            return False, orphaned_count
        else:
            logger.info(f"Referential integrity check passed.")
            return True, 0

    def run_all_checks(self, df: DataFrame, check_config: Dict) -> Dict:
        logger.info("Running all data quality checks...")
        results = {
            "table_name": check_config.get("table_name", "unknown"),
            "record_count": df.count(),
            "checks": {}
        }
        if "required_columns" in check_config:
            null_check_passed,null_counts = self.check_nulls(df,check_config["required_columns"])
            results["checks"]["null_check"] = {
                "passed": null_check_passed,
                "details": null_counts
            }
        if "key_columns" in check_config:
            dup_check_passed, dup_count = self.check_duplicates(df, check_config["key_columns"])
            results["checks"]["duplicate_check"] = {
                "passed": dup_check_passed,
                "details": {"duplicate_count": dup_count}
            }

        if "range_checks" in check_config:
            range_check_passed, range_counts = self.check_data_ranges(df, check_config["range_checks"])
            results["checks"]["range_check"] = {
                "passed": range_check_passed,
                "details": range_counts
            }

        results["overall_passed"] = all(check["passed"] for check in results["checks"].values())
        
        return results
