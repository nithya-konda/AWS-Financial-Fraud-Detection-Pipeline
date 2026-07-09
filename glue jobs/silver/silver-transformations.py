import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Initialize Glue Job
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

logger = glueContext.get_logger()

# ==========================================================
# Read Bronze Layer
# ==========================================================

logger.info("Reading Bronze Transaction Dataset...")

transactions_df = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/bronze/transactions/"
)

logger.info("Reading Bronze Identity Dataset...")

identity_df = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/bronze/identity/"
)

logger.info(f"Transaction Count : {transactions_df.count()}")
logger.info(f"Identity Count    : {identity_df.count()}")

# ==========================================================
# Join Transaction and Identity
# ==========================================================

logger.info("Joining Transaction and Identity datasets...")

silver_df = transactions_df.join(
    identity_df,
    on="TransactionID",
    how="left"
)

logger.info(f"Silver Row Count : {silver_df.count()}")

# ==========================================================
# Remove Duplicate Transactions
# ==========================================================

logger.info("Removing duplicate Transaction IDs...")

silver_df = silver_df.dropDuplicates(["TransactionID"])

logger.info(f"Rows after duplicate removal : {silver_df.count()}")

# ==========================================================
# Write Silver Layer
# ==========================================================

logger.info("Writing Silver Layer to S3...")

(
    silver_df.write
    .mode("overwrite")
    .parquet(
        "s3://amzn-s3-financial-fraud/silver/merged/"
    )
)

logger.info("Silver Layer successfully created.")

job.commit()