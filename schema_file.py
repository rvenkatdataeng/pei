# Databricks notebook source
from pyspark.sql.types import StructType,StructField, StringType

schema = {
    'Products': StructType([
    StructField("Product_ID", StringType(), True),
    StructField("Category", StringType(), True),
    StructField("Sub_Category", StringType(), True),
    StructField("Product_Name", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Price_per_product", StringType(), True)
    ])
}
