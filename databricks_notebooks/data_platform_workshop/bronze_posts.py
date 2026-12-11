# Databricks notebook source
df = (spark.read.format("xml")
      .option("rootTag", "posts")
      .option("rowTag", "row")
      .option("inferSchema", "true")
      .load("/Volumes/data_platform_workshop/default/my_volume/Posts.xml"))
display(df.limit(5))

# COMMAND ----------

# Ask Genie code to generate the Spark schema:
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

posts_schema = StructType([
    StructField("_AcceptedAnswerId", LongType(), nullable=True),
    StructField("_AnswerCount", LongType(), nullable=True),
    StructField("_Body", StringType(), nullable=True),
    StructField("_ClosedDate", TimestampType(), nullable=True),
    StructField("_CommentCount", LongType(), nullable=True),
    StructField("_CommunityOwnedDate", TimestampType(), nullable=True),
    StructField("_ContentLicense", StringType(), nullable=True),
    StructField("_CreationDate", TimestampType(), nullable=True),
    StructField("_FavoriteCount", LongType(), nullable=True),
    StructField("_Id", LongType(), nullable=True),
    StructField("_LastActivityDate", TimestampType(), nullable=True),
    StructField("_LastEditDate", TimestampType(), nullable=True),
    StructField("_LastEditorDisplayName", StringType(), nullable=True),
    StructField("_LastEditorUserId", LongType(), nullable=True),
    StructField("_OwnerDisplayName", StringType(), nullable=True),
    StructField("_OwnerUserId", LongType(), nullable=True),
    StructField("_ParentId", LongType(), nullable=True),
    StructField("_PostTypeId", LongType(), nullable=True),
    StructField("_Score", LongType(), nullable=True),
    StructField("_Tags", StringType(), nullable=True),
    StructField("_Title", StringType(), nullable=True),
    StructField("_ViewCount", LongType(), nullable=True),
])

# COMMAND ----------

# Use it in the new dataframe
df = (spark.read.format("xml")
      .option("rootTag", "posts")
      .option("rowTag", "row")
      # .option("inferSchema", "true")
      .schema(posts_schema)
      .load("/Volumes/data_platform_workshop/default/my_volume/Posts.xml"))
df.show(5)

# COMMAND ----------

from pyspark.sql.types import *

# COMMAND ----------

# The columns contain prefix `_` in the names, so we will remove them
new_column_names = [col[1:] for col in df.columns]
df = df.toDF(*new_column_names)

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog data_platform_workshop;
# MAGIC use schema default; 

# COMMAND ----------

(df.write
 .mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("raw_posts"))