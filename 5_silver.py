# Databricks notebook source
import dlt

# COMMAND ----------

from pyspark.sql.functions import col, round

# COMMAND ----------

def create_silver_table():

    @dlt.table(
        name='customer_product_orders',
        comment='Silver table that contains all the orders, customer and products data',
        partition_cols=["Order_Date"],
    )
    def silver_table():
        df_customer = dlt.read("pei_group.bronze_dq.customer")
        df_orders = dlt.read("pei_group.bronze_dq.orders")
        df_products = dlt.read("pei_group.bronze_dq.products")

        df_orders = df_orders.withColumn("profit", round(col("profit"),2))

        df_join = df_customer.join(df_orders, df_customer["Customer_ID"] == df_orders["Customer_ID"], "inner").join(df_products, df_orders["Product_ID"] == df_products["Product_ID"], "inner")

        df = df_join.select(df_orders["Customer_ID"],
                            col("Discount"),
                            col("Order_Date"),
                            df_orders["Order_ID"],
                            col("Price"),
                            df_orders["Product_ID"],
                            col("Profit"),
                            col("Quantity"),
                            col("Row_ID"),
                            col("Ship_Date"),
                            col("Ship_Mode"),
                            col("Customer_Name"),
                            col("Country"),
                            col("Category"),
                            col("Sub_Category")
                            )

        return df
    
create_silver_table()
