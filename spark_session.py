from pyspark.sql import SparkSession
import os

def get_spark(appname="App"):
    os.environ["HADOOP_HOME"] = "D:\\hadoop"
    os.environ["PATH"] += os.pathsep + "D:\\hadoop\\bin"
    
    spark = (SparkSession.builder.appName(appname)
             .master("local[*]")
             .config("spark.sql.showConsoleProgress", "false")
             .config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension"
                )
             .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog"
                )
             .getOrCreate())
    return spark