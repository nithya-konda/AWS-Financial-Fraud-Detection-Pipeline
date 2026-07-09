import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import unix_timestamp, lit

from pyspark.context import SparkContext

from pyspark.sql.functions import (
    col,
    from_unixtime,
    date_format,
    year,
    quarter,
    month,
    weekofyear,
    dayofmonth,
    dayofweek,
    when,
    monotonically_increasing_id,
    to_timestamp,
    to_date
)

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

logger.info("Reading Silver Curated Dataset")

df = spark.read.parquet(
    "s3://amzn-s3-financial-fraud/silver/curated/"
)

# ----------------------------------------------------
# IEEE Dataset Reference Timestamp
#
# Competition documentation uses an arbitrary start.
# We'll simulate a business calendar beginning
# from 2017-12-01.
# ----------------------------------------------------

BASE_UNIX = "2017-12-01 00:00:00"

date_df = (

    df.select("TransactionDT")

      .dropDuplicates()

      .withColumn(

          "EventTimestamp",

          from_unixtime(

              col("TransactionDT") +

              unix_timestamp(lit(BASE_UNIX))

          )

      )

      .withColumn(
          "EventTimestamp",
          to_timestamp("EventTimestamp")
      )

      .withColumn(
          "Date",
          to_date("EventTimestamp")
      )

      .withColumn(
          "Year",
          year("Date")
      )

      .withColumn(
          "Quarter",
          quarter("Date")
      )

      .withColumn(
          "Month",
          month("Date")
      )

      .withColumn(
          "MonthName",
          date_format("Date", "MMMM")
      )

      .withColumn(
          "Week",
          weekofyear("Date")
      )

      .withColumn(
          "Day",
          dayofmonth("Date")
      )

      .withColumn(
          "DayOfWeek",
          date_format("Date", "EEEE")
      )

      .withColumn(
          "DayOfWeekNumber",
          dayofweek("Date")
      )

      .withColumn(

          "IsWeekend",

          when(
              dayofweek("Date").isin([1,7]),
              "Yes"
          ).otherwise("No")

      )

)

# ----------------------------------------------------
# Surrogate Key
# ----------------------------------------------------

windowed = date_df.orderBy("Date")

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec = Window.orderBy("Date")

date_df = (

    date_df

    .withColumn(
        "DateKey",
        row_number().over(window_spec)
    )

)

# ----------------------------------------------------
# Reorder Columns
# ----------------------------------------------------

date_df = date_df.select(

    "DateKey",

    "TransactionDT",

    "EventTimestamp",

    "Date",

    "Year",

    "Quarter",

    "Month",

    "MonthName",

    "Week",

    "Day",

    "DayOfWeek",

    "DayOfWeekNumber",

    "IsWeekend"

)

logger.info(f"Dim_Date Count : {date_df.count()}")

# ----------------------------------------------------
# Write Gold Layer
# ----------------------------------------------------

date_df.write.mode("overwrite").parquet(

    "s3://amzn-s3-financial-fraud/gold/dim_date/"

)

logger.info("Dim_Date Created Successfully")

job.commit()