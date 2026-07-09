import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

from pyspark.sql.functions import (
    col,
    trim,
    upper,
    initcap,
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
# Build Card Dimension
# ----------------------------------------------------

dim_card = (

    df.select(
        "card1",
        "card4",
        "card6"
    )

    .fillna({
        "card1": -1,
        "card4": "Unknown",
        "card6": "Unknown"
    })

    .withColumn(
        "card4",
        upper(trim(col("card4")))
    )

    .withColumn(
        "card6",
        initcap(trim(col("card6")))
    )

    .dropDuplicates()

)

# ----------------------------------------------------
# Generate Surrogate Key
# ----------------------------------------------------

window_spec = Window.orderBy(
    "card1",
    "card4",
    "card6"
)

dim_card = (

    dim_card

    .withColumn(
        "CardKey",
        row_number().over(window_spec)
    )

)

# ----------------------------------------------------
# Reorder Columns
# ----------------------------------------------------

dim_card = dim_card.select(

    col("CardKey"),

    col("card1").cast("int").alias("CardIssuerID"),

    col("card4").alias("CardNetwork"),

    col("card6").alias("CardType")

)

logger.info(f"Dim_Card Count : {dim_card.count()}")

# ----------------------------------------------------
# Write Gold Layer
# ----------------------------------------------------

(
    dim_card.write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(
        "s3://amzn-s3-financial-fraud/gold/dim_card/"
    )
)

logger.info("Dim_Card Created Successfully")

job.commit()