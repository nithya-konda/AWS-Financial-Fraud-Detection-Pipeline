import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

from pyspark.sql.functions import (
    col,
    trim,
    lower,
    when,
    row_number
)

from pyspark.sql.window import Window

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
# Read Silver Curated Layer
# ----------------------------------------------------

logger.info("Reading Silver Curated Layer")

df = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/silver/curated/"
)

# ----------------------------------------------------
# Build Email Dimension
# ----------------------------------------------------

dim_email = (

    df.select(

        col("P_emaildomain").alias("PurchaserEmailDomain"),

        col("R_emaildomain").alias("RecipientEmailDomain")

    )

    .dropDuplicates()

    .fillna({

        "PurchaserEmailDomain":"Unknown",

        "RecipientEmailDomain":"Unknown"

    })

)

# ----------------------------------------------------
# Standardize Strings
# ----------------------------------------------------

dim_email = (

    dim_email

    .withColumn(
        "PurchaserEmailDomain",
        trim(col("PurchaserEmailDomain"))
    )

    .withColumn(
        "RecipientEmailDomain",
        trim(col("RecipientEmailDomain"))
    )

)

# ----------------------------------------------------
# Purchaser Provider
# ----------------------------------------------------

dim_email = (

    dim_email

    .withColumn(

        "PurchaserProvider",

        when(
            lower(col("PurchaserEmailDomain")).contains("gmail"),
            "Google"
        )

        .when(
            lower(col("PurchaserEmailDomain")).contains("yahoo"),
            "Yahoo"
        )

        .when(
            lower(col("PurchaserEmailDomain")).contains("hotmail") |
            lower(col("PurchaserEmailDomain")).contains("outlook") |
            lower(col("PurchaserEmailDomain")).contains("live"),
            "Microsoft"
        )

        .when(
            lower(col("PurchaserEmailDomain")).contains("icloud"),
            "Apple"
        )

        .otherwise("Other")

    )

)

# ----------------------------------------------------
# Recipient Provider
# ----------------------------------------------------

dim_email = (

    dim_email

    .withColumn(

        "RecipientProvider",

        when(
            lower(col("RecipientEmailDomain")).contains("gmail"),
            "Google"
        )

        .when(
            lower(col("RecipientEmailDomain")).contains("yahoo"),
            "Yahoo"
        )

        .when(
            lower(col("RecipientEmailDomain")).contains("hotmail") |
            lower(col("RecipientEmailDomain")).contains("outlook") |
            lower(col("RecipientEmailDomain")).contains("live"),
            "Microsoft"
        )

        .when(
            lower(col("RecipientEmailDomain")).contains("icloud"),
            "Apple"
        )

        .otherwise("Other")

    )

)

# ----------------------------------------------------
# Surrogate Key
# ----------------------------------------------------

window_spec = Window.orderBy(

    "PurchaserEmailDomain",

    "RecipientEmailDomain"

)

dim_email = (

    dim_email

    .withColumn(

        "EmailKey",

        row_number().over(window_spec)

    )

)

# ----------------------------------------------------
# Final Column Order
# ----------------------------------------------------

dim_email = dim_email.select(

    "EmailKey",

    "PurchaserEmailDomain",

    "RecipientEmailDomain",

    "PurchaserProvider",

    "RecipientProvider"

)

logger.info(f"Dim_Email Count : {dim_email.count()}")

# ----------------------------------------------------
# Write Gold Layer
# ----------------------------------------------------

dim_email.write.mode("overwrite").parquet(

    "s3://amzn-s3-financial-fraud/gold/dim_email/"

)

logger.info("Dim_Email Created Successfully")

job.commit()