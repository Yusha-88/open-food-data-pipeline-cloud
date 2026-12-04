import pandas as pd
import pandas_gbq
from urllib.error import HTTPError
import urllib3
from tqdm import tqdm 
import sys 
from google.oauth2 import service_account
import logging
from pathlib import Path
from google.cloud import bigquery
import json

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

PROJECT_ID = "open-food-bgq"
DATASET_ID = "open_food"
TABLE_ID = "open_food_staging_table"
TABLE_NAME = f"{DATASET_ID}.{TABLE_ID}"

SERVICE_ACCOUNT = "service_account.json"

credentials = service_account.Credentials.from_service_account_file(SERVICE_ACCOUNT)

url = 'https://static.openfoodfacts.org/data/en.openfoodfacts.org.products.csv.gz'
# Use below to speed up dev time instead of download the above each time. Make sure it's the latest version since new foods get added.
local_csv = 'en.openfoodfacts.org.products.csv.gz'

# Original CSV has 155 columns. Below are the most relevant. 
relevant_cols = [
    "product_name",
    "generic_name",
    "brands",
    "origins",
    "countries",
    "allergens",
    "nutriscore_score",
    "nutriscore_grade",
    "brand_owner",
    "environmental_score_score",
    "environmental_score_grade",
    "energy-kcal_100g",
    "energy_100g",
    "fat_100g",
    "saturated-fat_100g",
    "trans-fat_100g",
    "cholesterol_100g",
    "carbohydrates_100g",
    "sugars_100g",
    "added-sugars_100g",
    "fiber_100g",
    "proteins_100g",
    "salt_100g",
    "added-salt_100g"
] 

# Used to load_df function to coerce non-float values to NaN or null
numeric_cols = [
    "nutriscore_score",
    "environmental_score_score",
    "energy-kcal_100g",
    "energy_100g",
    "fat_100g",
    "saturated-fat_100g",
    "trans-fat_100g",
    "cholesterol_100g",
    "carbohydrates_100g",
    "sugars_100g",
    "added-sugars_100g",
    "fiber_100g",
    "proteins_100g",
    "salt_100g",
    "added-salt_100g"
]

# Ensure download url is working.
def check_url_response(url):
    logging.info("Checking URL...")
    http = urllib3.PoolManager()
    url_working = True

    response = http.request("HEAD",url)

    if 400 <= response.status < 600:
        url_working = False
    else:
        logging.info(f"HTTP Status: {response.status}")

    return url_working

# Optional function to use to check if source CSV schema has changed. Useful when running this code after a long inactive use period. 
def check_headers(column_list, url):
    invalid_columns = False
    logging.info("Checking headers...")
    try:       
        df = pd.read_csv(url, sep='\t', nrows=1)
        header_list = df.columns.tolist()
    except HTTPError as err:
        print(f"HTTP Error: {err}. Please check URL link.")
        exit()
    for column in column_list:
        if column not in header_list:
            print(f"{column} not found in file's headers.")
            invalid_columns = True
        else:
            pass
    if invalid_columns:
        print("Please double-check the column names in the original CSV.")
        exit()
    return None

# Extraction and transformation of CSV. Setting pandas to use chunks and turn into a TextFileReader not a Dataframe. TextFileReader is an iterator. 
def extract_transform_csv(url, columns_to_keep, nrows=None):
    logging.info("Starting download...")     
    df_iter = pd.read_csv(
        url, 
        sep='\t',
        nrows=nrows,
        usecols=columns_to_keep,
        iterator=True,
        low_memory=False,
        chunksize=100000
        )
    return df_iter

# Load open food df into Google BigQuery.
def load_df_to_database(Dataframe, numeric_cols):
    total_rows = 0
    logging.info("Uploading to BigQuery...")
    # Below is actually iterating over a TextFileReader since that's what extract_transform_csv() returns.
    for df_chunk in Dataframe:    
        total_rows += len(df_chunk)
        # Forces non-float values in float columns to NaN/null.
        for col in numeric_cols:
            df_chunk[col] = pd.to_numeric(df_chunk[col], errors = "coerce")
        pandas_gbq.to_gbq(
            df_chunk, 
            TABLE_NAME, 
            project_id=PROJECT_ID, 
            credentials=credentials, 
            progress_bar=True, 
            if_exists='append'
            )  
    logging.info(f"load_df finished. Number of rows uploaded: {total_rows:,}")

def query_all_rows(project_id, credentials):
    client = bigquery.Client(project_id, credentials)

    QUERY = (
        'SELECT COUNT(*)'
        'FROM `open-food-bgq.open_food.open_food_staging_table`;'
    )
    query_job = client.query(QUERY)
    rows = query_job.result()

    for row in rows:
        total_rows_gbq = row[0]

    return total_rows_gbq


def count_null_rows(project_id, credentials):
    client = bigquery.Client(project_id, credentials)

    QUERY = (
        'SELECT COUNT(*)'
        'FROM `open-food-bgq.open_food.open_food_staging_table`'
        'WHERE product_name IS NULL AND nutriscore_grade IS NULL;'
    )

    query_job = client.query(QUERY)
    rows = query_job.result()

    for row in rows:
        total_null_rows_gbq = row[0]

    return total_null_rows_gbq

# TODO: Add error checking
def drop_null_rows(project_id, credentials):
    client = bigquery.Client(project_id, credentials)

    QUERY = (
        'DELETE FROM `open-food-bgq.open_food.open_food_staging_table`'
        'WHERE product_name IS NULL AND nutriscore_grade IS NULL ;'
    )

    query_job = client.query(QUERY)

    return True

# TODO Add error checking
def create_main_table(project_id, credentials):
    client = bigquery.Client(project_id, credentials)

    QUERY = (
        'CREATE TABLE `open-food-bgq.open_food.open_food_table` AS SELECT * FROM `open-food-bgq.open_food.open_food_staging_table`;'
    )

    client.query(QUERY)

    return True

def drop_all_tables(project_id, credentials):
    client = bigquery.Client(project_id, credentials)

    QUERY_1 = (
        'DROP TABLE IF EXISTS `open-food-bgq.open_food.open_food_staging_table`'
    )

    QUERY_2 = (
        'DROP TABLE IF EXISTS`open-food-bgq.open_food.open_food_table`'
    )

    logging.info(client.query(QUERY_1).result)
    logging.info(client.query(QUERY_2).result)

    # For error checking: See if the results return an _EmptyRowIterator instance 

# TODO: Create index for Australian foods

def main():
    # num_rows_to_extract = 1000000
    # check_headers(relevant_cols, url)

    # Command-line argument to use locally downloaded file or link from Open Food Facts. Download the file before using this function. 
    if len(sys.argv) < 2:
        logging.critical("Please use either 'local-file' or 'download-file' command-line arguments. Eg, 'python pipeline.py local-file'.")
        sys.exit()
    elif sys.argv[1] == 'local-file':
        csv_file = 'en.openfoodfacts.org.products.csv.gz'
    elif sys.argv[1] == 'download-file':
        csv_file = url

    # Check URL is working fine.
    if check_url_response(url):
        logging.info("URL okay. Downloading CSV...")
    else:
        logging.critical("Open Food Facts URL not responding. Shutting down pipeline.")
        sys.exit()

    # Drop existing tables in BigQuery
    drop_all_tables(PROJECT_ID, credentials)

    # Load and clean CSV file.   
    try:
        open_food_df = extract_transform_csv(csv_file, relevant_cols)
        logging.info("Finished extract and transform")
    except FileNotFoundError:
        logging.critical('File not found. Download file locally first.')
        sys.exit()

    # Upload data to BigQuery.
    load_df_to_database(open_food_df, numeric_cols)

    # Get row count from staging table in BigQuery.
    total_rows_gbq = query_all_rows(PROJECT_ID, credentials)
    logging.info(f'Total rows in BigQuery {total_rows_gbq:,}')

    # Return all null rows
    total_null_rows_gbq = count_null_rows(PROJECT_ID, credentials)
    logging.info(f'Total null rows to drop in BigQuery {total_null_rows_gbq:,}')

    # Drop null rows and re-count
    if drop_null_rows(PROJECT_ID, credentials) and total_null_rows_gbq != 0:
        logging.info(f'{total_null_rows_gbq} rows dropped')

    # Moved cleaned data to main table
    if create_main_table(PROJECT_ID, credentials):
        logging.info('Main table created in BigQuery.')


    logging.info("Finished")

if __name__ == "__main__":
    main()

