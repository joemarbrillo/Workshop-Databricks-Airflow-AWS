# Databricks notebook source
stg_posts_df = spark.table("data_platform_workshop.default.stg_posts")

# COMMAND ----------

from pyspark.sql import DataFrame
import pyspark.sql.functions as F

# COMMAND ----------

def posts_top_tags(stg_posts_df: DataFrame) -> DataFrame:
    return (
        stg_posts_df
        .withColumn("tag_exploded", F.explode("TagsArray"))
        .groupBy("tag_exploded")
        .agg(F.approx_count_distinct("PostId").alias("tags_count"))
        .orderBy(F.col("tags_count").desc())
    )

marts_top_tags_df = posts_top_tags(stg_posts_df)
marts_top_tags_df.write.mode("overwrite").saveAsTable("data_platform_workshop.default.marts_top_tags")

# COMMAND ----------

display(marts_top_tags_df.limit(5))