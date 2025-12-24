# Databricks notebook source
import dlt

# COMMAND ----------

from pyspark.sql.functions import year, col

# COMMAND ----------

def create_gold_table():

    @dlt.table(
        name='customer_profits',
        comment='Gold table that contains all the customer profits',
        partition_cols=["Year"],
    )
    def gold_table():
        df_cpo = dlt.read("pei_group.silver.customer_product_orders")

        df = df_cpo.withColumn("Year", year(col("Order_Date")))

        df = df.groupBy("Year", "Category", "Sub_Category", "Customer_ID").agg({"Profit": "sum"}).withColumnRenamed("sum(Profit)", "Profit")

        return df
    
create_gold_table()
