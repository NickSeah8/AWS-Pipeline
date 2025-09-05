import json
import boto3
import os

glue = boto3.client('glue')
s3 = boto3.client('s3')

def lambda_handler(event, context):
    # Parse bucket and object key from the S3 event
    for record in event['Records']:
        bucket = record['s3']['bucket']['name']
        key = record['s3']['object']['key']
        
        print(f"New/updated file detected: s3://{bucket}/{key}")
        
        # Decide which Glue job and crawler to run based on bucket
        if "bronze" in bucket:
            job_name = os.environ['BRONZE_JOB']
            crawler_name = "premier-league-pipeline-bronze-crawler"
        elif "silver" in bucket:
            job_name = os.environ['SILVER_JOB']
            crawler_name = "premier-league-pipeline-silver-crawler"
        elif "gold" in bucket:
            job_name = os.environ['GOLD_JOB']
            crawler_name = "premier-league-pipeline-gold-crawler"
        else:
            print("No matching job found for this bucket/key")
            continue

        # Start Glue job
        response = glue.start_job_run(JobName=job_name)
        print(f"Triggered Glue job {job_name}, RunId: {response['JobRunId']}")

        # Start Glue crawler
        if crawler_name:
            glue.start_crawler(Name=crawler_name)
            print(f"Triggered Glue crawler: {crawler_name}")
    
    return {"status": "done"}