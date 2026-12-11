# Databricks notebook source
raw_posts_df = spark.read.table("data_platform_workshop.default.raw_posts")

# COMMAND ----------

display(raw_posts_df.limit(3))

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql import DataFrame

def split_tag_into_array(df):
    return df.withColumn("TagsArray", F.split(F.col("tags"), r"\|"))

def rename_columns(df):
    return df.withColumnRenamed("Id", "PostId")

def map_post_type(df):
    map_data = [
        (1, "Question"),
        (2, "Answer"),
        (3, "Orphaned tag wiki"),
        (4, "Tag wiki excerpt"),
        (5, "Tag wiki"),
        (6, "Moderator nomination"),
        (7, "Wiki placeholder"),
        (8, "Privilege wiki"),
        (9, "Article"),
        (10, "HelpArticle"),
        (12, "Collection"),
        (13, "ModeratorQuestionnaireResponse"),
        (14, "Announcement"),
        (15, "CollectiveDiscussion"),
        (17, "CollectiveCollection"),
    ]

    map_schema = StructType([
        StructField("PostTypeId", IntegerType()),
        StructField("PostType", StringType()),
    ])

    map_df = spark.createDataFrame(map_data, map_schema)
        
    return df.join(F.broadcast(map_df),
                   df["PostTypeId"] == map_df["PostTypeId"], "left").drop(map_df["PostTypeId"])

stg_posts_df = (
    raw_posts_df
    .transform(split_tag_into_array)
    .transform(rename_columns)
    .transform(map_post_type)
)

# COMMAND ----------

stg_posts_df.explain()

# COMMAND ----------

display(stg_posts_df.limit(3))

# COMMAND ----------

# DBTITLE 1,Incremental Upsert
from delta.tables import DeltaTable
import pyspark.sql.functions as F

def incremental_upsert(dest_table: str, df: DataFrame, unique_key: str, updated_at: str, full_refresh=False):
    if not spark.catalog.tableExists(dest_table) or full_refresh:
        (df.write
         .format("delta")
         .mode("overwrite")
         .option("overwriteSchema", "true")
         .saveAsTable(dest_table)
         )
    else:
        last_max = (
            spark.table(dest_table)
            .agg(F.max(updated_at).alias("max_ts"))
            .collect()[0]["max_ts"]
        )

        incr_df = df.filter(F.col(updated_at) > last_max)

        if not incr_df.rdd.isEmpty:
            delta_table = DeltaTable.forName(spark, dest_table)
            (
                delta_table.alias("t")
                    .merge(
                        source=incr_df.alias("s"),
                        condition=f"s.{unique_key} = t.{unique_key}"
                    )
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
            )

# COMMAND ----------

dest_table = "data_platform_workshop.default.stg_posts"
incremental_upsert(dest_table, stg_posts_df, "PostId", "CreationDate", True)

# COMMAND ----------

# DBTITLE 1,Optimize Spark Write
# MAGIC %skip
# MAGIC spark.table(dest_table).rdd.getNumPartitions()

# COMMAND ----------

# MAGIC %skip
# MAGIC incremental_upsert(dest_table, stg_posts_df.repartition(4), "PostId", "CreationDate", False)

# COMMAND ----------

# spark.conf.set("spark.sql.shuffle.partitions", 4)

# COMMAND ----------

dbutils.library.restartPython()