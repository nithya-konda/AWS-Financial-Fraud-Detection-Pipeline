import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import trim, col

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

logger = glueContext.get_logger()

# ==========================================================
# Read Silver Merged Layer
# ==========================================================

logger.info("Reading Silver Merged Dataset")

df = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/silver/merged/"
)

# ==========================================================
# Remove Duplicate Transactions
# ==========================================================

logger.info("Removing duplicate TransactionIDs")

df = df.dropDuplicates(["TransactionID"])

# ==========================================================
# Handle Missing Values
# ==========================================================

logger.info("Handling missing values")

df = df.fillna({
    "DeviceType": "Unknown",
    "DeviceInfo": "Unknown",
    "P_emaildomain": "Unknown",
    "R_emaildomain": "Unknown",
    "card4": "Unknown",
    "card6": "Unknown"
})

# ==========================================================
# Standardize String Columns
# ==========================================================

logger.info("Standardizing string columns")

string_columns = [
    "ProductCD",
    "card4",
    "card6",
    "DeviceType",
    "DeviceInfo",
    "P_emaildomain",
    "R_emaildomain"
]

for column_name in string_columns:
    if column_name in df.columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )

# ==========================================================
# Data Quality Metrics
# ==========================================================

logger.info(f"Total Records : {df.count()}")

fraud_count = df.filter(col("isFraud") == 1).count()
non_fraud_count = df.filter(col("isFraud") == 0).count()

logger.info(f"Fraud Records : {fraud_count}")
logger.info(f"Non-Fraud Records : {non_fraud_count}")

# ==========================================================
# Write Curated Silver Layer
# ==========================================================

logger.info("Writing Curated Silver Dataset")

(
    df.write
      .mode("overwrite")
      .partitionBy("isFraud")
      .parquet(
          "s3://amzn-s3-financial-fraud/silver/curated/"
      )
)

logger.info("Curated Silver Layer Created Successfully")

job.commit()