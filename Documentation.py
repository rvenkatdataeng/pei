# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Medallion Architecture

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC A medallion architecture is a data design pattern used to logically organize data in a lakehouse, with the goal of incrementally and progressively improving the structure and quality of data as it flows through each layer of the architecture (from Bronze ⇒ Silver ⇒ Gold layer tables). Medallion architectures are sometimes also referred to as "multi-hop" architectures.

# COMMAND ----------

# MAGIC %md
# MAGIC # Architecture Flow of Implementation.

# COMMAND ----------

# MAGIC %md
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/1.png)
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/2.png)
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/3.png)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # Landing:
# MAGIC
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/pei_landing_files.png)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # Bronze
# MAGIC
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/bronze_1.png)
# MAGIC
# MAGIC ## Read the raw data and load into bronze customer table.
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/bronze_customer.png)
# MAGIC
# MAGIC ##Read the raw data and load into bronze orders table.
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/bronze_orders.png)
# MAGIC
# MAGIC ##Read the raw data and load into bronze products table.
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/bronze_products.png)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #Bronze DQ
# MAGIC
# MAGIC Data quality checks are performed on bronza tables and failed records are loaded into quarantine. For example all the invalid phone number records been loaded.
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/bronze_dq_customer_quarantine.png)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #Silver
# MAGIC
# MAGIC Silver table performs the joins across the tables and applies the required transformations.
# MAGIC
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/silver.png)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #Gold
# MAGIC
# MAGIC Gold layer performs the aggregations and creates the summary table.
# MAGIC
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/gold.png)

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #SQL Queries
# MAGIC
# MAGIC Profit by year
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/query1.png)
# MAGIC
# MAGIC Profit by year + product category
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/query2.png)
# MAGIC
# MAGIC Profit by customer
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/query3.png)
# MAGIC
# MAGIC Profit by year + customer
# MAGIC ![](/Volumes/pei_group/bronze/landing/images/query4.png)