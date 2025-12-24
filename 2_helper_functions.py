# Databricks notebook source
# MAGIC %md
# MAGIC Define all the helper functions that can be used across the notebooks.

# COMMAND ----------

# MAGIC %pip install pandas openpyxl 
# MAGIC

# COMMAND ----------

import pandas as pd

# COMMAND ----------

from pyspark.sql import DataFrame as SparkDataFrame


# COMMAND ----------

def read_csvfile(location, schema):
  '''
    This function takes in a location and schema as an arguments and returns a dataframe for the file type csv.
  '''
  return spark.read.format("csv").schema(schema).option("header", "true").option("quote", "\"").option("escape", "\"").load(f"{location}")

def read_jsonfile(location):
  '''
    This function takes in a location as an arguments and returns a dataframe for the file type json.
  '''
  df = spark.read.format("json").option("multiline", "true").load(f"{location}")
  df = df.withColumnsRenamed({"Customer ID": "Customer_ID", 
                              "Order Date": "Order_Date", 
                              "Order ID": "Order_ID",
                              "Product ID": "Product_ID",
                              "Row ID": "Row_ID",
                              "Ship Date": "Ship_Date",
                              "Ship Mode": "Ship_Mode"})
  return df

# def read_excelfile(location):
#   '''
#     This function takes in a location as an arguments and returns a dataframe for the file type excel.
#   '''
#   return spark.read.format("com.crealytics.spark.excel").option("header", "true").load(f"{location}")

def read_excelfile(location):
  df = pd.read_excel(location)
  df["phone"] = df["phone"].astype(str)
  df.rename(columns={'Customer ID': 'Customer_ID', 'Customer Name': 'Customer_Name', 'Postal Code': 'Postal_Code'}, inplace=True)
  if not isinstance(df, SparkDataFrame):
    df = spark.createDataFrame(df)
  return df

def listfiles(location):
  '''
    This function takes in a location as an argument and returns a list of files in the location.
  '''
  return dbutils.fs.ls(location)

def write_to_table(df, table_name):
  '''
    This function takes in a dataframe and table name as arguments and writes the dataframe to a table.
  '''
  df.write.format("delta").mode("append").saveAsTable(table_name)

