# Databricks notebook source
df = (spark.read.format("xml")
      .option("rootTag", "users")
      .option("rowTag", "row")
      .option("inferSchema", "true")
      .load("/Volumes/data_platform_workshop/default/my_volume/Users.xml")
      )

# COMMAND ----------

display(df.show(5))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

users_schema = StructType([
    StructField("_AboutMe", StringType(), nullable=True),
    StructField("_AccountId", LongType(), nullable=True),
    StructField("_CreationDate", TimestampType(), nullable=True),
    StructField("_DisplayName", StringType(), nullable=True),
    StructField("_DownVotes", LongType(), nullable=True),
    StructField("_Id", LongType(), nullable=True),
    StructField("_LastAccessDate", TimestampType(), nullable=True),
    StructField("_Location", StringType(), nullable=True),
    StructField("_Reputation", LongType(), nullable=True),
    StructField("_UpVotes", LongType(), nullable=True),
    StructField("_Views", LongType(), nullable=True),
    StructField("_WebsiteUrl", StringType(), nullable=True),
])

# COMMAND ----------

df = (
    spark.read.format("xml")
    .option("rootTag", "users")
    .option("rowTag", "row")
    .schema(users_schema)
    .load("/Volumes/data_platform_workshop/default/my_volume/Users.xml")
)

# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

# The columns contain prefix `_` in the names, so we will remove them
new_column_names = [col[1:] for col in df.columns]
df = df.toDF(*new_column_names)

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog data_platform_workshop;
# MAGIC use schema default; 

# COMMAND ----------

(
    df.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("raw_users")
)