import sys
import boto3
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Glue Job setup
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Defining configuration variables
gold_db = "premier-league-pipeline-gold-db"
jdbc_url = "jdbc:postgresql://premier-league-pipeline-database.c90ae4aimt59.ap-southeast-2.rds.amazonaws.com:5432/mydb"
user = "postgres"
password = "premier-league"

# Get all the tables in the Glue Gold DB
client = boto3.client('glue')
paginator = client.get_paginator('get_tables')
table_names = []

# For loop so that table names don't need to be hardcoded
for page in paginator.paginate(DatabaseName=gold_db):
    for table in page['TableList']:
        table_names.append(table['Name'])

print("Found tables in gold layer database:", table_names)

# Loop through tables and write to Amazon RDS database
for tbl in table_names:
    print(f"Processing table: {tbl}")

    # Read table from Glue Data Catalog
    dyf = glueContext.create_dynamic_frame.from_catalog(
        database=gold_db,
        table_name=tbl
    )
    
    # Convert to Spark DataFrame
    df = dyf.toDF()
    
    # Write to Amazon RDS PostgreSQL database
    (
        df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", tbl)       # RDS table name = Glue table name
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")            # Overwrite existing table
        .save()
    )
    
    print(f"Finished writing table {tbl} to Aurora")

# Ensuring job has run
job.commit()
