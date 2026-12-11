# Databricks notebook source
stg_posts_df =  spark.table("data_platform_workshop.default.stg_posts")
raw_users_df = spark.table("data_platform_workshop.default.raw_users")

# COMMAND ----------

# DBTITLE 1,Create a One Big Table
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

# COMMAND ----------

def post_users_OBT(stg_posts_df: DataFrame, raw_users_df: DataFrame) -> DataFrame:
    return (
        stg_posts_df
        .alias("posts")
        .withColumnRenamed("CreationDate", "PostCreationDate")
        .join(
            other=raw_users_df.withColumnRenamed("CreationDate", "UserCreationDate").alias("users"),
            on=F.col("posts.OwnerUserId") == F.col("users.Id"),
            how="left"
        )
    )

marts_posts_user_df = post_users_OBT(stg_posts_df, raw_users_df)

# COMMAND ----------

marts_posts_user_df.write.mode("overwrite").saveAsTable("data_platform_workshop.default.marts_posts_user")

# COMMAND ----------

display(spark.table("data_platform_workshop.default.marts_posts_user").limit(3))