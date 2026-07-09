import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext

from pyspark.sql.functions import (
    col,
    when,
    trim,
    lower,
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
# Read Silver Curated
# ----------------------------------------------------

logger.info("Reading Silver Curated Layer")

df = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/silver/curated/"
)

# ----------------------------------------------------
# Create Device Dimension
# ----------------------------------------------------

dim_device = (

    df.select(
        "DeviceType",
        "DeviceInfo"
    )

    .dropDuplicates()

    .fillna({
        "DeviceType":"Unknown",
        "DeviceInfo":"Unknown"
    })

    .withColumn(
        "DeviceType",
        trim(col("DeviceType"))
    )

    .withColumn(
        "DeviceInfo",
        trim(col("DeviceInfo"))
    )

    .withColumn(

        "DeviceCategory",

        when(
            lower(col("DeviceType"))=="mobile",
            "Mobile"
        )

        .when(
            lower(col("DeviceType"))=="desktop",
            "Desktop"
        )

        .otherwise("Other")

    )

)

# ----------------------------------------------------
# Generate Surrogate Key
# ----------------------------------------------------

window_spec = Window.orderBy(
    "DeviceType",
    "DeviceInfo"
)

dim_device = (

    dim_device

    .withColumn(
        "DeviceKey",
        row_number().over(window_spec)
    )

)

# ----------------------------------------------------
# Reorder Columns
# ----------------------------------------------------

dim_device = dim_device.select(

    "DeviceKey",

    "DeviceType",

    "DeviceInfo",

    "DeviceCategory"

)

logger.info(f"Dim_Device Count : {dim_device.count()}")

# ----------------------------------------------------
# Write Gold Layer
# ----------------------------------------------------

dim_device.write.mode("overwrite").parquet(

    "s3://amzn-s3-financial-fraud/gold/dim_device/"

)

logger.info("Dim_Device Created Successfully")

job.commit()