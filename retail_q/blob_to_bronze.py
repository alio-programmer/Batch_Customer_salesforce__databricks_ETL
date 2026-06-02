# Databricks notebook source
#read CSV files using the autoloader
df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("cloudFiles.schemaLocation", "/Volumes/retail_q/volumes/blob_source/_schema")
      .option("header", "true")
      .option("inferSchema", "true")
      .load("/Volumes/retail_q/volumes/blob_source/transaction_source/")
)

#write to bronze table - process available data and stop
query = (df.writeStream
         .option("checkpointLocation", "/Volumes/retail_q/volumes/blob_source/_checkpoint")
         .trigger(availableNow=True)
         .toTable("retail_q.blob_bronze.transactions")
)

query.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from retail_q.blob_bronze.transactions; 

# COMMAND ----------

