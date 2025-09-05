import requests
import pandas as pd
import boto3
import os
from dotenv import load_dotenv
from io import StringIO

# Initializing S3 client
s3 = boto3.client("s3")

# Loading .env credentials file and defining headers
load_dotenv()

API_KEY = os.environ.get("RAPIDAPI_KEY")
API_HOST = os.environ.get("RAPIDAPI_HOST")
API_BASE_URL = os.environ.get("RAPIDAPI_BASE_URL")
S3_BUCKET = os.environ.get("BUCKET_NAME")
S3_PREFIX = os.environ.get("PREFIX_NAME")
S3_REGION = os.environ.get("AWS_REGION")

HEADERS = {
    "x-rapidapi-key": API_KEY,
    "x-rapidapi-host": API_HOST
}

# Creating function that uploads the specified dataframes to your AWS S3 bucket as JSON files
def upload_to_s3(df, filename):
    buffer = StringIO()
    df.to_json(buffer, orient="records", lines=True)
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=f"{S3_PREFIX}/{filename}",
        Body=buffer.getvalue()
    )
    print(f"Uploaded {filename} to s3://{S3_BUCKET}/{S3_PREFIX}/{filename}")

# Function to gather schedule data - can change to whatever year desired
def schedule(year=2025):            # Change the year value if you want different years
    URL = API_BASE_URL + "/schedule"
    params = {"year": year}

    response = requests.get(URL, headers=HEADERS, params=params)

    if response.status_code == 200:
        data = response.json()
        print(data)
    else:
        print(f"Error {response.status_code}: {response.text}")

    matches = []
    for date, match_list in data.get("schedule", {}).items():
        for match in match_list:
            match["match_date"] = date
            matches.append(match)
    
    df = pd.json_normalize(matches, sep="_")

    # Can remove this line if you want different seasons
    if "season_year" in df.columns:
        df = df[df["season_year"] == 2025]

    upload_to_s3(df, "Schedule.json")

#########################   This function is for scoreboard data, but there doesn't seem to be much for the current season so is not currently in use   #########################
'''
# Function to gather scoreboard data - can change to whatever year desired
def scoreboard(year=2025):            # Change the year value if you want different years
    URL = API_BASE_URL + "/scoreboard"
    params = {"year": year}

    response = requests.get(URL, headers=HEADERS, params=params)

    if response.status_code == 200:
        data = response.json()
        print(data)
    else:
        print(f"Error {response.status_code}: {response.text}")

    matches = []
    for date, match_list in data.get("scoreboard", {}).items():
        for match in match_list:
            match["match_date"] = date
            matches.append(match)
    
    df = pd.json_normalize(matches, sep="_")

    # Can remove this line if you want different seasons
    if "season_year" in df.columns:
        df = df[df["season_year"] == 2025]

    upload_to_s3(df, "Scoreboard.json")
'''
    
def main():
    schedule()
    # scoreboard()

if __name__ == "__main__":
    main()