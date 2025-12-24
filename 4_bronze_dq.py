# Databricks notebook source
import dlt

# COMMAND ----------

from pyspark.sql.functions import col, length, regexp_replace, trim, to_date, expr
from pyspark.sql.types import DateType

# COMMAND ----------

def create_customer_bronze_dq():
    rules = {
        "valid_customer_id": "Customer_ID IS NOT NULL",
        "invalid_phoneno": "invalid_phoneno = FALSE"
    }
    quarantine_rules = "NOT({0})".format(" AND ".join(rules.values()))

    @dlt.table(
        name='customer_bronze_dq_temp',
        comment='Clean Customer data from bronze layer',
        temporary=True,
        partition_cols=["is_quarantined"],
    )
    @dlt.expect_all(rules)
    def customer_bronze_dq():
        df = dlt.readStream("pei_group.bronze.customer")
        df= (df.withColumn("invalid_phoneno",col("phone").rlike("^[^0-9]+$") | (length(regexp_replace(col("phone"),"[^0-9]","")) <10))
               .withColumn("Customer_Name",trim(regexp_replace(regexp_replace(col("Customer_Name"),"[^a-zA-Z0-9\\s]",""),"\\s+"," ")))
               .withColumn("is_quarantined", expr(quarantine_rules)))
        return df
    
    @dlt.table
    def customer():
        return spark.read.table("LIVE.customer_bronze_dq_temp").filter("is_quarantined=false")

    @dlt.table
    def customer_quarantine():
        return spark.read.table("LIVE.customer_bronze_dq_temp").filter("is_quarantined=true")

# COMMAND ----------

def create_orders_bronze_dq():
    rules = {
        "valid_customer_id": "Customer_ID IS NOT NULL",
        "valid_order_id": "Order_ID IS NOT NULL",
        "valid_product_id": "Product_ID IS NOT NULL"
    }
    quarantine_rules = "NOT({0})".format(" AND ".join(rules.values()))

    @dlt.table(
        name='orders_bronze_dq_temp',
        comment='Clean Orders data from bronze layer',
        temporary=True,
        partition_cols=["is_quarantined"],
    )
    @dlt.expect_all(rules)
    def orders_bronze_dq():
        df = dlt.readStream("pei_group.bronze.orders")
        df= (df.withColumn("Order_Date",to_date(col("Order_Date"), "d/M/yyyy"))
               .withColumn("Ship_Date",to_date(col("Ship_Date"), "d/M/yyyy"))
               .withColumn("is_quarantined", expr(quarantine_rules)))
        return df
    
    @dlt.table
    def orders():
        return spark.read.table("LIVE.orders_bronze_dq_temp").filter("is_quarantined=false")

    @dlt.table
    def orders_quarantine():
        return spark.read.table("LIVE.orders_bronze_dq_temp").filter("is_quarantined=true")

# COMMAND ----------

def create_products_bronze_dq():
    rules = {
        "valid_product_id": "Product_ID IS NOT NULL"
    }
    quarantine_rules = "NOT({0})".format(" AND ".join(rules.values()))

    @dlt.table(
        name='products_bronze_dq_temp',
        comment='Clean products data from bronze layer',
        temporary=True,
        partition_cols=["is_quarantined"],
    )
    @dlt.expect_all(rules)
    def products_bronze_dq():
        df = dlt.readStream("pei_group.bronze.products")
        df= (df.withColumn("Price_per_product", col("Price_per_product").cast("double"))
              .withColumn("is_quarantined", expr(quarantine_rules)))
        return df
    
    @dlt.table
    def products():
        return spark.read.table("LIVE.products_bronze_dq_temp").filter("is_quarantined=false")

    @dlt.table
    def products_quarantine():
        return spark.read.table("LIVE.products_bronze_dq_temp").filter("is_quarantined=true")

# COMMAND ----------

create_customer_bronze_dq()
create_orders_bronze_dq()
create_products_bronze_dq()