import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

from pyspark.sql.functions import col

# ----------------------------------------------------
# Initialize Glue Job
# ----------------------------------------------------

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()

glueContext = GlueContext(sc)

spark = glueContext.spark_session

job = Job(glueContext)

job.init(args['JOB_NAME'], args)

logger = glueContext.get_logger()

# ----------------------------------------------------
# Read Silver Curated
# ----------------------------------------------------

logger.info("Reading Silver Curated")

silver_df = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/silver/curated/"
)

# ----------------------------------------------------
# Read Dimensions
# ----------------------------------------------------

logger.info("Reading Dimensions")

dim_date = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/gold/dim_date/"
)

dim_device = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/gold/dim_device/"
)

dim_email = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/gold/dim_email/"
)

dim_card = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/gold/dim_card/"
)

# ----------------------------------------------------
# Data Quality
# ----------------------------------------------------

silver_df = silver_df.filter(
    col("TransactionID").isNotNull()
)

silver_df = silver_df.filter(
    col("TransactionAmt").isNotNull()
)

silver_df = silver_df.dropDuplicates(
    ["TransactionID"]
)

# ----------------------------------------------------
# Lookup DateKey
# ----------------------------------------------------

fact_df = silver_df.join(

    dim_date,

    on="TransactionDT",

    how="left"

)

# ----------------------------------------------------
# Lookup DeviceKey
# ----------------------------------------------------

fact_df = fact_df.join(

    dim_device,

    on=["DeviceType","DeviceInfo"],

    how="left"

)

# ----------------------------------------------------
# Lookup EmailKey
# ----------------------------------------------------

fact_df = fact_df.join(

    dim_email,

    (

        (fact_df.P_emaildomain == dim_email.PurchaserEmailDomain)

        &

        (fact_df.R_emaildomain == dim_email.RecipientEmailDomain)

    ),

    "left"

)

# ----------------------------------------------------
# Lookup CardKey
# ----------------------------------------------------

fact_df = fact_df.join(

    dim_card,

    (
        fact_df.card1.eqNullSafe(dim_card.CardIssuerID)
    ) &
    (
        fact_df.card4.eqNullSafe(dim_card.CardNetwork)
    ) &
    (
        fact_df.card6.eqNullSafe(dim_card.CardType)
    ),

    "left"

)

# ----------------------------------------------------
# Select Fact Columns
# ----------------------------------------------------


fact_df = fact_df.select(

    col("TransactionID").cast("long").alias("TransactionID"),

    col("DateKey").cast("int").alias("DateKey"),

    col("DeviceKey").cast("int").alias("DeviceKey"),

    col("EmailKey").cast("int").alias("EmailKey"),

    col("CardKey").cast("int").alias("CardKey"),

    col("TransactionAmt").cast("double").alias("TransactionAmt"),

    col("ProductCD").cast("string").alias("ProductCD"),

    col("isFraud").cast("int").alias("isFraud")

)

logger.info(f"Fact Row Count : {fact_df.count()}")

# ----------------------------------------------------
# Write Fact Table
# ----------------------------------------------------

(
    fact_df.write
    .mode("overwrite")
    .partitionBy("isFraud")
    .option("compression","snappy")
    .parquet(
        "s3://amzn-s3-financial-fraud/gold/fact_transactions/"
    )
)

logger.info("Fact_Transactions Created Successfully")

job.commit()