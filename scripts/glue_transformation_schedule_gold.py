import sys
import boto3
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrameCollection
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
from awsglue import DynamicFrame

# Function that 
def clear_bucket_new_df(glueContext, dfc) -> DynamicFrameCollection:
    # Clear bucket first
    s3 = boto3.resource("s3")
    bucket_name = "premier-league-pipeline-gold"
    bucket = s3.Bucket(bucket_name)
    bucket.objects.all().delete()
    print(f"Cleared all objects in bucket: {bucket_name}")

    # Get the first DynamicFrame from the collection
    df = dfc.select(list(dfc.keys())[0])

    # Return a *new* collection with just this frame
    return DynamicFrameCollection({"CustomTransform0": df}, glueContext)

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node root_competitors
root_competitors_node1756189804710 = glueContext.create_dynamic_frame.from_catalog(database="premier-league-pipeline-silver-db", table_name="root_competitors", transformation_ctx="root_competitors_node1756189804710")

# Script generated for node root
root_node1756191365714 = glueContext.create_dynamic_frame.from_catalog(database="premier-league-pipeline-silver-db", table_name="root", transformation_ctx="root_node1756191365714")

# Script generated for node root_teams
root_teams_node1756189817494 = glueContext.create_dynamic_frame.from_catalog(database="premier-league-pipeline-silver-db", table_name="root_teams", transformation_ctx="root_teams_node1756189817494")

# Script generated for node SQL Query
SqlQuery0 = '''
SELECT id AS game_id, competitors AS schedule_id, to_timestamp(`date`, "yyy-MM-dd'T'HH:mm'Z'") AS date, completed, istie AS tie_flag, attnd AS attendance, format_regulation_periods, venue_id, venue_fullname, venue_address_city, atvs_atvstext AS score
FROM schedule
ORDER BY id;
'''
SQLQuery_node1756191405109 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"schedule":root_node1756191365714}, transformation_ctx = "SQLQuery_node1756191405109")

# Script generated for node Join
root_competitors_node1756189804710DF = root_competitors_node1756189804710.toDF()
root_teams_node1756189817494DF = root_teams_node1756189817494.toDF()
Join_node1756189836078 = DynamicFrame.fromDF(root_competitors_node1756189804710DF.join(root_teams_node1756189817494DF, (root_competitors_node1756189804710DF['id'] == root_teams_node1756189817494DF['id']) & (root_competitors_node1756189804710DF['`competitors.val.id`'] == root_teams_node1756189817494DF['`teams.val.id`']), "left"), glueContext, "Join_node1756189836078")

# Script generated for node Custom Transform
CustomTransform_node1756703654798 = clear_bucket_new_df(glueContext, DynamicFrameCollection({"Join_node1756189836078": Join_node1756189836078}, glueContext))

# Script generated for node SQL Query
SqlQuery1 = '''
SELECT id AS id, `competitors.val.id` AS team_id, `competitors.val.abbrev` AS team_abv, `competitors.val.displayname` AS team_name, `competitors.val.location` AS team_location, `competitors.val.shortname` AS team_shortname, `competitors.val.ishome` AS home_flag, `competitors.val.score` AS goals, COALESCE(`competitors.val.winner`, FALSE) AS winner_flag
FROM schedule_teams
ORDER BY id;
'''
SQLQuery_node1756190522130 = sparkSqlQuery(glueContext, query = SqlQuery1, mapping = {"schedule_teams":CustomTransform_node1756703654798}, transformation_ctx = "SQLQuery_node1756190522130")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1756191405109, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1756687617411", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1756689751343 = glueContext.getSink(path="s3://premier-league-pipeline-gold", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1756689751343")
AmazonS3_node1756689751343.setCatalogInfo(catalogDatabase="premier-league-pipeline-gold-db",catalogTableName="schedule")
AmazonS3_node1756689751343.setFormat("glueparquet", compression="snappy")
AmazonS3_node1756689751343.writeFrame(SQLQuery_node1756191405109)

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1756190522130, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1756687617411", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1756689756924 = glueContext.getSink(path="s3://premier-league-pipeline-gold", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1756689756924")
AmazonS3_node1756689756924.setCatalogInfo(catalogDatabase="premier-league-pipeline-gold-db",catalogTableName="schedule_teams")
AmazonS3_node1756689756924.setFormat("glueparquet", compression="snappy")
AmazonS3_node1756689756924.writeFrame(SQLQuery_node1756190522130)
job.commit()