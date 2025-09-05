import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
import boto3

# Glue job setup
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Defining constants
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""
BRONZE_DB = "premier-league-pipeline-bronze-db"
SILVER_BUCKET = "premier-league-pipeline-silver"
SILVER_DB = "premier-league-pipeline-silver-db"

# Reading the bronze layer json data
bronze_frame = glueContext.create_dynamic_frame.from_catalog(
    database=BRONZE_DB,
    table_name="schedule_json",
    transformation_ctx="bronze_frame"
)

# Relationalizing the data - separating the nested arrays into separate dataframes
relationalized_frames = bronze_frame.relationalize(
    root_table_name="root",
    staging_path=f"s3://premier-league-pipeline-silver"
)

# Clearing the data in s3 silver bucket
def clear_s3_bucket(bucket: str, prefix: str):
    s3 = boto3.resource("s3")
    bucket_obj = s3.Bucket(bucket)
    bucket_obj.objects.filter(Prefix=prefix).delete()

# Function to ensure data quality is up to standard, and then write to the S3 bucket and update Glue Data Catalog
def write_frame_to_s3_and_catalog(frame: DynamicFrame, table_name: str):
    # Evaluate data quality
    dq_frame = EvaluateDataQuality().process_rows(
        frame=frame,
        ruleset=DEFAULT_DATA_QUALITY_RULESET,
        publishing_options={
            "dataQualityEvaluationContext": f"EvaluateDataQuality_{table_name}",
            "enableDataQualityResultsPublishing": True
        },
        additional_options={
            "dataQualityResultsPublishing.strategy": "BEST_EFFORT",
            "observations.scope": "ALL"
        }
    )

    # Define the S3 path for this table
    table_path = f"s3://{SILVER_BUCKET}/{table_name}/"

    # Delete previous data in silver S3 bucket
    clear_s3_bucket(SILVER_BUCKET, f"{table_name}/")

    # Write new data
    glueContext.write_dynamic_frame.from_options(
        frame=dq_frame,
        connection_type="s3",
        format="glueparquet",
        connection_options={
            "path": table_path,
            "partitionKeys": [],
            "catalogDatabase": SILVER_DB,
            "catalogTableName": table_name,
            "updateBehavior": "UPDATE_IN_DATABASE"
        },
        format_options={"compression": "snappy"},
        transformation_ctx=f"s3_silver_output_{table_name}"
    )

# Write all relationalized tables and overwrite the previous
for table_name in relationalized_frames.keys():
    frame = relationalized_frames.select(table_name)
    write_frame_to_s3_and_catalog(frame, table_name)

# Ensure job has run
job.commit()