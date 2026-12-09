# claims_etl.py
import sys
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField,
                               StringType, IntegerType, DoubleType)

# First 20 columns of the CMS DE-SynPUF inpatient file (verify the order
# against the file header, as in Lab 1).
IP_SCHEMA = StructType([
    StructField("DESYNPUF_ID", StringType()),
    StructField("CLM_ID", StringType()),
    StructField("SEGMENT", IntegerType()),
    StructField("CLM_FROM_DT", StringType()),
    StructField("CLM_THRU_DT", StringType()),
    StructField("PRVDR_NUM", StringType()),
    StructField("CLM_PMT_AMT", DoubleType()),
    StructField("NCH_PRMRY_PYR_CLM_PD_AMT", DoubleType()),
    StructField("AT_PHYSN_NPI", StringType()),
    StructField("OP_PHYSN_NPI", StringType()),
    StructField("OT_PHYSN_NPI", StringType()),
    StructField("CLM_ADMSN_DT", StringType()),
    StructField("ADMTNG_ICD9_DGNS_CD", StringType()),
    StructField("CLM_PASS_THRU_PER_DIEM_AMT", DoubleType()),
    StructField("NCH_BENE_IP_DDCTBL_AMT", DoubleType()),
    StructField("NCH_BENE_PTA_COINSRNC_LBLTY_AM", DoubleType()),
    StructField("NCH_BENE_BLOOD_DDCTBL_LBLTY_AM", DoubleType()),
    StructField("CLM_UTLZTN_DAY_CNT", IntegerType()),
    StructField("NCH_BENE_DSCHRG_DT", StringType()),
    StructField("CLM_DRG_CD", StringType()),
])


def build_spark(local):
    builder = SparkSession.builder.appName("claims-etl")
    if local:   # only on a laptop; on Dataproc the cluster supplies the master
        builder = (builder.master("local[*]")
                          .config("spark.driver.host", "127.0.0.1")
                          .config("spark.driver.bindAddress", "127.0.0.1"))
    return builder.getOrCreate()


def add_dates(df):
    return (df.withColumn("admit_dt", F.to_date("CLM_ADMSN_DT", "yyyyMMdd"))
              .withColumn("disch_dt", F.to_date("NCH_BENE_DSCHRG_DT", "yyyyMMdd"))
              .withColumn("admit_yr", F.year("admit_dt")))


def bad_row_flag():
    cond = (F.col("CLM_ID").isNull()
            | F.col("admit_dt").isNull()
            | (F.col("disch_dt") < F.col("admit_dt")))
    return F.coalesce(cond, F.lit(False))   # never null: null means "not flagged"


def main(src, dst, local=False):
    spark = build_spark(local)
    print("Spark version:", spark.version)

    raw = spark.read.option("header", True).schema(IP_SCHEMA).csv(src)
    clean = add_dates(raw).withColumn("is_bad", bad_row_flag())
    clean.cache()   # reused by the next three actions

    stats = clean.agg(F.count("*").alias("rows"),
                      F.sum(F.col("is_bad").cast("int")).alias("bad_rows")).first()
    print(f"rows={stats['rows']} bad_rows={stats['bad_rows']}")

    good = clean.filter(~F.col("is_bad")).drop("is_bad").dropDuplicates(["CLM_ID"])
    bad = clean.filter(F.col("is_bad")).drop("is_bad")

    base = dst.rstrip("/")
    good.write.mode("overwrite").partitionBy("admit_yr").parquet(f"{base}/claims")
    bad.write.mode("overwrite").parquet(f"{base}/quarantine")

    spark.stop()


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a != "--local"]
    main(args[0], args[1], local="--local" in sys.argv)