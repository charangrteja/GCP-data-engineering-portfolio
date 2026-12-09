# check.py
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check").getOrCreate()
df = spark.read.parquet("gs://gcp_charan_learning_1/dataproc-pyspark/output/curated/claims")
df.groupBy("admit_yr").count().orderBy("admit_yr").show()
df.filter("admit_yr = 2009").explain()