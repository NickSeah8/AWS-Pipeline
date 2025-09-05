# Premier League AWS Pipeline Project

![Premier League Logo](screenshots/pl.jpg)

## Introduction
This project is designed to demonstrate an end-to-end ETL data pipeline using the Amazon Web Services (AWS) technology stack.

Data is ingested from an API (in this case the publicly available Premier League data via RapidAPI), processed using AWS Glue ETL Jobs, stored in S3 buckets (which are configured as data lake locations to simulate an AWS governed data lake) layered via a medallion architecture structure (bronze, silver, gold), and finally pushed into an Amazon RDS PostgreSQL relational database.

The pipeline is constructed to be fully automated using an AWS Lambda function and S3 event notification triggers.

## Main Goals
The 6 main goals for this project consisted of the following:

1. Demonstrate a complete AWS data pipeline - from the raw data ingestion stage to the creation of a queryable relational database and displaying how each AWS service interacts.

2. Implement a medallion architecture styled data lake - organize the data within the AWS stack into Bronze (raw data), Silver (cleansed and structured), and Gold (standardized, curated and queryable) layers.

3. Automate workflows - use AWS Lambda and S3 event notification triggers to run the entire pipeline off the initial data ingestion script, removing the need for any manual intervention.

4. Ensure secure and governed data handling - using AWS Lake Formation for access control, permissions, versioning, and data governance.

5. Provide a reusable template - create Python and PySpark scripts for data ingestion, Glue jobs and Lambda functions, as well as IAM roles and permission policies that can be adapted for future pipelines that utilize different datasets.

6. Enable easy querying and reporting - allow analysts to query data directly in Athena, or using RDS for BI and analytics

## Folder Layout
```
premier-league-aws-pipeline/
│
├── scripts/
│   ├── get_data.py                             # downloads Premier League data via RAPIDAPI
│   ├── glue_transformation_silver.py           # PySpark script for AWS Glue transformations going from the Bronze to Silver layer
│   ├── glue_transformation_gold.py             # PySpark script for AWS Glue transformations going from the Silver to Bronze layer
│   ├── pushing_gold_to_db.py                   # PySpark script for pushing the data from the gold layer into a relational database
│   └── PUT_lambda_automation.py                # Python scripts for AWS Lambda automation of pipeline
│
├── screenshots/                                # where the screenshots in the step-by-step process are kept
│
├── .env                                        # file that holds all environment variable credentials
├── README.md
├── requirements.txt                            # dependencies
└── .gitignore                                  # ignore raw data
```

## Project Overview & Architecture Flow

The architectural flow of the pipeline is as follows:

**Premier League API** ➔ **Bronze S3** (raw, messy JSON) ➔ **Silver S3** (cleaned, standardized parquet) ➔ **Gold S3** (curated, analytics-ready tables) ➔ **Amazon RDS PostgreSQL** (querying & BI consumption) 

The data processing stages of the project are as follows:

**Data Ingestion via Local Python Script** ➔ **Bronze to Silver Transformation** ➔ **Silver to Gold Transformation** ➔ **Gold to Relational Database** ➔ **Automation of Pipeline**

1. Data Ingestion via Local Python Script
    - Data is retrieved from the Premier League API using a Python script and stored in the Bronze S3 bucket as raw JSON.

2. Bronze to Silver Transformation 
    - AWS Glue ETL job that cleans and structures the JSON data into parquet format in the Silver S3 bucket, as well as opening up the nested JSON arrays within the original JSON and spreading them out into 4 different tables.

3. Silver to Gold Transformation 
    - Further transformations, joins, and standardization of the data applied via Glue ETL job to produce analytics-ready parquet files in the Gold S3 bucket and tables in the Glue Data Catalog database. 

4. Gold to Relational Database 
    - Curated Gold data is pushed into an Amazon RDS PostgreSQL database for querying and reporting.

5. Automation of Pipeline 
    - AN AWS Lambda function is used, triggered by S3 event notifications, to run the end-to-end pipeline whenever the initial data ingestion script is run and new data is ingested

## Pipeline Workflow Step-by-Step Process

![AWS](screenshots/AWS.png)

### Step 1 - Preparing API, S3 bucket configuration, and permission access

The first thing to do is to find an API to use for the pipeline. For my example, we'll be using the basic free tier of RapidAPI's Premier League API, so create an account for the RapidAPI website. When recreating this pipeline, you can use any type of API data as long as you have the relevant credentials.

This leads on to the next stage - the initial data ingestion. The **get_data.py** script is set up with functions specific for gathering JSON data the Premier League API contains, but the basic skeleton can be used for many different APIs. Once you have the credentials, save them to their correct variables in the .env file, which will hold these as environment variables in the Python environment.

You'll notice that for the **get_data.py** script, we want to ingest the data straight into the raw data S3 bucket, or the bronze layer. To do this, we'll need to set some of the bucket details as environment variables. This means we need to begin creating our AWS stack.

If you don't already have access to AWS, or if you're creating this pipeline for learning purposes, make a free AWS trial. Known as the Free Plan, this gives you $200 free credits and allows your account to operate for 6 months.

![Creating S3 Buckets](screenshots/creating-buckets.png)

The first AWS service we'll use is Amazon S3. In the console, navigate to S3 and choose create bucket. Call it something relating to the bucket being the bronze layer and enable versioning. Everything else should be the default, including the encryption type (which should be SSE-S3 and doesn't require complex user key management). You should also create a prefix (which basically functions as a folder) - in my example we are simply working with data from the 2025 season, I have named it '2025'.

![Bucket Prefix](screenshots/bucket-prefix.png)

Since we're creating the bronze bucket, go ahead and create the silver and gold S3 buckets too. Once you are done, your S3 bucket UI should look something like below:

![Medallion Buckets](screenshots/medallion-buckets.png)

When working within the AWS environment, you can operate as the root user (logging in initially off your email) or you can work off a user created in IAM, which is a serice that allows for secure control of access to all the AWS resources and services.

Since the next step involves turning the S3 buckets into foundational storage layers of a data lake, and AWS Lake Formation limits root user access to data governance and how its' permission model operates, we will want to create a user, give it relevant Lake Formation permissions and work off this user going forward. 

Below are the permission policies that you should attach (AdministratorAccess is especially important, since we will be giving permission policies to other roles going forward using this user)

![Lake Formation User Permission Policies](screenshots/lake-formation-user-policies.png)

We now need to register the S3 bucket locations as data lake locations - go to dashboard and select register location in data lake setup. Register the location for each of the buckets as shown below.

![Register S3 Data Lake Locations](screenshots/lake-formation-registering-s3-locations.png)

The final thing we want to do in regarding Lake Formation permissions for now is to add an LF-Tag and attach it to our IAM user. These allow us to manage permissions and organize data by attaching metadata tags to our Data Catalog resources, which we will discuss after our initial ingestion stage.

We want there to be particular permissions for our bronze, silver, and gold layers, so list them as values and assign it to the IAM user we just created.

![Creating LF Tag](screenshots/create-lf-tag.png)

### Step 2 - Initial Ingest of API data

We can now run our **get_data.py** script so we have some raw data in the bronze layer to play with. Remember to fill in the .env AWS variables with your bronze bucket information. I have used just the schedule data for this example, but there are a number of endpoints in the Premier League API to use if you wish. Check the bronze layer S3 bucket to ensure the data ingested correctly.

One thing that should be mentioned before proceeding is the Principle of Least Privilege when it comes to privacy control and cybersecurity.

When giving users permission, they should be granted only the minimum access rights necessary to perform their tasks. Since we're only working off one user in this example and not maintaining a company wide network of permissions, we will be granting all required administrator permissions to our main user.

However, for the maintenance of a typical company's data lake, the following permission levels for various users would be the recommended structure:

| Layer  | Access Description                                                                                    | Database Permissions | Table Permissions             |
| ------ | ----------------------------------------------------------------------------------------------------- | -------------------- | ----------------------------- |
| Bronze | Read/write: ingestion + ETL jobs.<br>No analyst access.                                               | Super            | Select, Alter                 |
| Silver | Read/write: ETL/curation jobs.<br>Limited analyst access (Quality Assurance only).                                   | None                 | Select, Insert, Alter, Delete |
| Gold   | Read-only: analysts, BI tools, ML consumers.<br>Write: only trusted jobs publishing curated datasets. | None                 | Select                        |

Now that we have data in our raw bronze layer, we want to start creating the structure of each stage of the pipeline. This involves ensuring each stage has accessible metadata, found in the AWS Glue Data Catalog, and that we can view them via a Glue database and table. 

To view the data in AWS Glue, we want to extract the metadata in order to discover its' schema and populate the tables, so to do that we need to create a crawler.

![Creating Crawler](screenshots/creating-crawler.png)

Call it something that references it to the bronze layer, and connect it to the S3 bucket as shown below. Since our pipeline will be overwriting previous data everytime we reingest (various ways to do this such as shifting old data into a deprecated folder, etc.), we can choose crawl all sub-folders everytime the crawler is run.

![Creating Crawler 2](screenshots/creating-crawler-2.png)

Before we continue creating the crawler, we need to discuss the hierarchical structure of organizing and maintaining metadata within AWS Glue Data Catalog.

The catalog itself is the central repository for all the data within an AWS region (for this example, we are simply using the Sydney based region, and repositories are partitioned via region), and you can only have one catalog per region. The database then provides a grouping of all your various tables (almost like a container), and the tables are the metadata definitions that describe the location, schema, and structure of the data.

To break it down more simply, think of AWS as a library. This is how it would be spread out:

Catalog = bookshelf

Databases = shelves

Tables = books

Continuing through creating the crawler, we now need to set it up with an IAM role. You can create one within the creating crawler steps, but this will only add permission policies for Glue and not anything else.

In this case, go to the IAM service in the console and create a new role for the crawler. Set it up with the below permission policies:

![Crawler Role Settings](screenshots/crawler-role-settings.png)

We now need to link the crawler to the bronze layer database.

Go ahead and add database to create a new one within AWS Glue. This will automatically assign it to the default catalog and the one the crawler is located in.

While you're at it, create a database for each medallion level. If you're creating the database within the AWS Lake Formation service, you can set the location to the corresponding S3 bucket to automatically add data location permissions (more on that later), but since we'll need particular permissions, feel free to ignore this for now.

![Creating Crawler 3](screenshots/creating-crawler-3.png)

Finally, repeat the steps of creating the crawler and database for the silver and gold medallion layers.

### Step 3 - Granting more permissions

Now that the database has been added we can create the crawler, but before we run it we need to grant a few more permissions. This step is where the creation of our LF-Tags previously is important.

Go to AWS Lake Formation and click on the data permissions tab. After selecting grant permissions, we want to grant both our user and our crawler IAM role some key permissions that give it access to creating and editing our created Glue databases and tables.

![Lake Formation Permissions](screenshots/lake-formation-permissions.png)\

Next, we want to make sure all database permissions are available - you can select Super so that all individual permissions are added.

![Lake Formation Permissions 2](screenshots/lake-formation-permissions-2.png)

Finally, we want to use the LF-Tags we made previously. While this isn't crucial for how we have set up our pipeline, as I mentioned before, these tags allow resources to be given permissions.

They also can be attached to users and roles so that groups can be formed who have particular permissions. This is a good practice to get into, even though it isn't required for us considering we're only working off one user.

![Lake Formation Permissions 3](screenshots/lake-formation-permissions-3.png)

For good practice, you would assign each particular group their relevant permissions for each medallion layer using each of the different values we assigned to our LF-Tag key as shown above.

Once you're finished, select grant and we can now see each principal and their data permissions in a list. The final thing we want to do is to grant permissions based off data locations.

Go to the data locations tab in AWS Lake Formation, select the grant button and add the IAM user and crawler role to each S3 bucket. Once you do that, it should look something like the screenshot below. 

Note - there is an additional principal granted permission for the gold database. This is for the Glue IAM role we will create in the next step, so make sure to come back and grant it permission to the gold S3 bucket later.

![Lake Location Permissions](screenshots/lake-location-permissions.png)

Now that we've run the crawler, if you select tables under Data Catalog in Glue, you can see there should be tables created now based off the data you ingested into the bronze S3 bucket. If you're using the Premier League API schedule endpoint, you can see now that we have a schema, there are a number of nested json arrays which will need to be cleaned.

### Step 4 - Moving data from bronze to silver layer

This step is where the 'transform' part of the ETL process really begins. We need to create an AWS Glue ETL Job, but before we begin that, we need to create a new IAM role for the Glue Jobs we'll be running in this pipeline. Make sure to add the below permission policies:

![IAM Glue Role Permissions](screenshots/glue-job-permissions.png)

Within this repository, the **glue_transformation_schedule_silver.py** PySpark script is the process used to enact the bronze to silver transformations. Basically, it opens up the nested json arrays and adds them to their own individual tables, while also maintaining the original json and creating a table for it, after deleting the columns that originally contained the nested jsons.

Create the Glue job as a script editor, making sure the engine is set to Spark and the language is Python. Paste the code in (edit it first if using different API endpoints or a different dataset) and run it. You should see something like below if successful.

![Glue Job Finished](screenshots/glue-job-finished-running.png)

After the script has run, go to the silver s3 bucket and make sure the parquet files holding the metadata have been saved.

If using the Premier League API, it should have 4 different prefixes for the 4 different tables, and the parquet files should be saved similar to below (the prefix within the main prefix/folder holds another parquet file)

![Prefix Metadata in Bucket](screenshots/root-temporary-objects.png)

Since we created the crawler for the silver layer earlier, and have set all the necessary permissions, we can run that now to infer the schema from the parquet files and create the tables. Check to make sure 4 different tables with a prefix 'root' have been created.

To ensure our schema is correct and that data has been added to the tables, we can query these tables using SQL to check everything is in order. We don't yet need to create a relational database to do this, as the AWS service Amazon Athena is serverless. Go to Amazon Athena and query something similar to the screenshot below to examine the data.

![Athena Query Silver](screenshots/querying-silver-tables-athena.png)

In a typical medallion style pipeline, the silver layer would be where the transformations have occurred, but in this case we have just opened up the nested data and got them available for basic querying. The next step will be where we clean and standardize the data and push it into the gold layer.

### Step 5 - Moving data from silver to gold layer

We now want to create the Glue job to push data from the silver to gold layer. Below is a screenshot of the visual ETL UI that I used to create the job, although you can also find the PySpark script in **glue_transformation_schedule_gold.py**.

![Visual UI Glue Job](screenshots/visual-ui-gold-transformations.png)

If you want to see the data preview at each step, make sure to add the Glue Job IAM role when prompted.

In the script, we can see that Spark SQL queries are being used to transform the data. While one table with broadcast data is left out, the tables with competitor and teams data is joined and named 'schedule_teams', while the main root data is named 'schedule'.

Ensure the S3 bucket targets are the gold layer buckets. Make sure to select Data Catalog update options as 'Create a table in the Data Catalog and on subsequent runs, update the schema and add new partitions'. This is because the script should theoretically create the tables and place the data straight in, and we want to read the metadata every time the job is run.

Despite having it in the catalog database and tables, we still want the metadata in S3 as a design choice so we have queryable backup data kept in a low memory consumption format.

What I have implemented next in my pipeline is not the best practice, but was more of a workaround to a problem. The script has a function that clears the whole bucket and saves the new data, as opposed to archiving the old data. While this would be desirable, duplicate rows were being created every new run of the job.

Check the data has been transformed and stored in Glue correctly by querying the tables in Amazon Athena.

### Step 6 - Pushing data from gold to database

The final stage of the pipeline involves pushing the data from the gold layer into a relational PostgreSQL database so it is ready for BI consumption, querying, and reporting.

To do this, we first need to set up a relational database - we can do this by using Amazon RDS. Go to Aurora and RDS by searching it in the console and choose create database.

![Create RDS](screenshots/create-rds-database.png)

Under configuration, for this example we'll create a PostgreSQL database, so select this. We need to make sure to name the DB instance, as well as set up a master username and password for the database (helps keep the database secure). Choose something that you'll remember.

![Create RDS 2](screenshots/create-rds-database-2.png)

After creating the database, we now want to set up a connection between AWS Glue and RDS.

Go to the Data Catalog dropdown in AWS Glue and select Connections, followed by create connection. For the data source you'll want to select Amazon Aurora, and this is because AWS Glue treats Aurora and standard RDS instances due to the use of JDBC as a source of connectivity (before realizing the free trial of AWS doesn't support Aurora, I was intending to set up the database as Aurora, which is why the Glue job has Aurora in the name).

![Connection Details](screenshots/connection-details.png)

Enter all the details of the database we just created, and after creating the connection, make sure the database is publicly accessible.

Next, we now need to go to EC2. While we're not making an actual EC2 instance, we do need to alter the security group.

For context, every AWS region comes with a default VPC (Virtual Private Cloud, provides a private computing environment for cloud resources), and each VPC comes with a default security group (virtual firewall, controls inbound and outbound network traffic).

Go to Security Groups within the EC2 interface and select the default security group (which you can see is connected to our default VPC, more on that later). We now need to edit the inbound and outbound rules to the following (first screenshot is inbound, second screenshot is outbound). Changing these rules will ensure we can access the database from 443 ports, as well as move data out if we need.

![Security Group Inbound Rules](screenshots/security-group-rules-inbound.png)

![Security Group Outbound Rules](screenshots/security-group-rules-outbound.png)

Now we need to edit our default VPC. This will allow us to connect to our database via our Glue jobs, thus providing permission for the final push of our data from gold to our database to occur.

Navigate to VPC and select endpoints. Create the S3 gateway endpoint, as well as the other 3 interface endpoints with the relevant service names as shown in the screenshot below. It also shows the policies we need to add to our Glue endpoint to ensure our automation works later on.

![VPC Glue Endpoint Policies](screenshots/vpc-glue-endpoint-policies.png)

Now if we test our connection to the database, we can see that the connection is good once we enter all our authentication details and paste the correct URL endpoint (found under the connectivity & security tab in our database).

The URL endpoint should follow a URL similar to this (postgres at the end is the default and should be replaced if you speicified a different database name when creating the instance. This should **not** be confused with the instance identifier):

- jdbc:postgresql://premier-league-pipeline-database.c90ae4aimt59.ap-southeast-2.rds.amazonaws.com:5432/postgres

Make sure to use a GUI tool that supports PostgreSQL databases. In this instance, I've tested using DBeaver.

![DBeaver Test Connection](screenshots/dbeaver-database-connection.png)

The last thing we now need to do is create our gold to database Glue Job, which can be found in the script **pushing_gold_to_db.py**. Once it has been created, add the database connection we made earlier under Job details.

![Glue Job VPC Connection](screenshots/glue-job-vpc-connection.png)

Now we can run the Glue job and check the PostgreSQL database to ensure data has been successfully pushed from the gold layer to the RDS instance. If there are any errors, one thing to double check is whether the Glue VPC endpoint has the correct subnet for the current AWS region attached.

![Correct Subnet](screenshots/adding-correct-subnet-to-security-group.png)

![Check Database Post Job](screenshots/checking-gold-to-database-job.png)

### Step 7 - Automating pipeline through lambda function and s3 triggers

Congratulations, you have completed the AWS pipeline from initial ingestion to the final reporting database layer! There's one last thing you'll want to do before pushing this project aside, and that is something extremely crucial to modern data engineering - automating the process.

To do this, we're going to create an AWS Lambda function that will execute off an S3 Event Notification trigger. You can find the code for our lambda function that will execute our different Glue ETL Jobs when an object is PUT in one of the three different medallion layer S3 buckets in the **PUT_lambda_automation.py** script.

Go to AWS Lambda from the console and select create function. Call it something related to your data, and open up the additional configurations dropdown. Enable VPC and choose the VPC we used for our RDS database. Do the same for the Subnet and Security Groups.

![Creating Lambda Function](screenshots/creating-lambda-function.png)

Click create function and you'll be able to paste the code into the AWS Lambda Visual Studio Code UI environment. Ensure you have added the names of the Glue ETL Jobs as environment variables as shown in the screenshot below.

![Lambda Environment Variables](screenshots/lambda-environment-variables.png)

By creating the lambda function, there should automatically have been an IAM role created.

Go to the configuration tab and select permissions. You should see a link that will take you to the IAM role. Make sure the permission policies below are attached so that the function can execute properly. If you have edited your Lambda function to perform additional actions, it may require different permission policies to be added.

![Lambda Permission Policies](screenshots/lambda-permission-policies.png)

The last thing we need to do is set up the S3 Event Notification triggers. You can select add trigger in the AWS Lambda UI, or you can do it directly in the S3 bucket, it sets it up the same.

I did it by going to each S3 bucket, selecting the properties tab and choosing create event notification under event notifications. Below is how the setup should look - make sure to set up a trigger for each of the S3 buckets.

![PUT Event Notification](screenshots/put-event-notification.png)

Now we can see whether the function works. Go back to your AWS Lambda function and select the test tab.

Input the bucket name and the key of the data that will be PUT into the bucket so we can check if the function will run when data is PUT. If it says 'Executing function: succeeded' like below, you should be good to go testing the pipeline automation.

![Testing Lambda](screenshots/testing-lambda.png)

The final step now is to rerun the initial **get_data.py** script. Check in AWS Glue to ensure the Glue ETL Jobs for each medallion layer run sequentially. If everything looks like it is working as it should, then you officially have created an automated Amazon Web Services pipeline.

Give yourself a pat on the back, you've done well. 😊

## Author & Contact

**Nicholas Seah**
* GitHub: [NickSeah8](https://github.com/NickSeah8)
* LinkedIn: [Nicholas Seah](https://www.linkedin.com/in/nicholas-seah8/)
* Email: nseah8@gmail.com

## Project Data Source

Data used is publicly available and sourced from the [RAPIDAPI Premier League API](https://rapidapi.com/yuvr99-WHTEITBQbOc/api/premier-league18)

---

*This project is built for learning and portfolio demonstration purposes.*

