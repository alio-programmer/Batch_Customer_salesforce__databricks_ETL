from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="Accounts",
    comment="account data from sales force cleaned"
)

@dp.expect_or_drop("no null id", "Id IS NOT NULL")
@dp.expect("non null name", "customer_name IS NOT NULL")

def account_clean():
    source_df = spark.readStream.table("retail_q.salesforce_bronze.account")
    return source_df.select(
        F.col('Id').alias("id"),
        F.col("IsDeleted").alias("is_deleted"),
        F.trim(F.upper(F.col("Name"))).alias("customer_name"),
        F.col("Type").alias("type"),
        F.col("ParentId").alias("parent_id"),
        F.col("BillingStreet").alias("billing_street"),
        F.col("BillingCity").alias("billing_city"),
        F.col("BillingState").alias("billing_state"),
        F.col("ShippingStreet").alias("shipping_street"),
        F.col("ShippingCity").alias("shipping_city"),
        F.col("ShippingState").alias("shipping_state"),
        F.col("ShippingPostalCode").alias("shipping_postal_code"),
        F.col("ShippingCountry").alias("shipping_country"),
        F.col("Phone").alias("phone"),
        F.col("Website").alias("website"),
        F.coalesce(F.col("Industry"), F.lit("UNKNOWN")).alias("industry"),
        F.col("AnnualRevenue").alias("annual_revenue"),
        F.col("NumberOfEmployees").alias("number_of_employess"),
        F.col("Description").alias("description"),
        F.when(F.col("__END_AT").isNull(), True).otherwise(False).alias("is_active")
    )