# Open Food Facts ETL Pipeline

A Python pipeline that extracts the Open Food Facts dataset, selects nutrition-relevant columns, cleans and validates the data, and loads it into Google BigQuery.

## What This Does

- Downloads the Open Food Facts CSV from a remote URL (or uses a local file for development)
- Processes the large CSV in chunks to keep memory bounded
- Selects only nutrition-relevant columns before loading
- Coerces invalid numeric values to null using `pd.to_numeric(errors='coerce')`
- Loads the cleaned data into Google BigQuery using `pandas_gbq`


## Architecture
Open Food Facts CSV (remote URL)
↓
Python + pandas (chunked read, column selection)
↓
Numeric coercion (pd.to_numeric, errors='coerce')
↓
Google BigQuery (pandas_gbq, append mode)


## How to Run
<!-- TO DO -->

## Key Design Decisions

**Chunked processing.** The full CSV is several GB. Loading it into memory at once would exhaust available RAM. Reading in chunks of 500,000 rows keeps memory bounded and allows the pipeline to run on a laptop.

**Column selection before loading.** The original CSV has 155 columns. Only 24 are relevant to nutrition analysis. Selecting columns before loading reduces BigQuery storage cost and speeds up downstream queries.

**Numeric coercion.** The source data is messy—numeric columns sometimes contain strings, empty values, or malformed numbers. Coercing to null instead of crashing means the pipeline continues, and the bad data is visible in BigQuery rather than silently dropped.

**Append mode.** Uses append mode as data is loaded in chunks and this stops one chunk overwriting another in BigQuery. 

**Staging table** Source data had ~400k rows with null values. Staging table used to delete those rows before moving to the main table. Also useful for checking for any problems during the upload process. 

## What Broke During Development
- **Memory overload.** Tried downloading the entire 10gb CSV into a dataframe but that wouldn't work. Used panda's chunking function and TextFileReader object to handle the volume of data. 
- **Records overwriting.** Initially, only a single chunk of records (eg, 100k rows) would be uploaded. Since data is in chunks, each new uploaded chunk overwrote the previous. Fixed by changing pandas.to_gbq() if_exists parameter = append. 
- **The redirect issue.** The download URL redirects to S3. The initial HTTP check used a GET request and hung because there was no read timeout. Fixed by using HEAD requests for the check and adding retries with backoff.
- **The schema mismatch.** Float-type columns had non-float values in the data source. Used pandas to force these values to be null instead of crashing the pipeline. 
- **The test failure.** The unit test passed a single DataFrame to a function that expected an iterator. Fixed by passing a list containing the test DataFrame and adding a comment clarifying the input needed."

## What I'd Do Differently at Scale

- **Storage format.** Switch from CSV to Parquet. Columnar storage reads only the columns you need and compresses better.
- **Orchestration.** Use Airflow or Cloud Scheduler + Cloud Run Jobs for reliable scheduling and retries.

## Testing

Unit tests cover the numeric coercion logic. Run with:

pytest

### Change log:

3/12/2026 - Created functions to drop all null rows from staging table and upload to main table in BigQuery. 

2/12/2026 - Added SQL queries for logging results from Google BigQuery after upload.

1/12/2026 - Updated README with design decisions. 

30/11/2026 - Added command-line argument code to use either local csv or from Open Food's link.

26/11/2026 - Added unit tests via pytest. 

25/11/2026 - Added check_url_response function.

04/10/2026 - Added a fix that forced non-float values in float columns to convert to NaN/null. All records now upload to GBQ.

19/09/2026 - Updated Dockerfile for the app to run inside a container.

14/09/2026 - Majority of records uploaded to GBQ.

13/09/2026 - Added Conversion Error exception to let upload into Google BigQuery.

12/09/2026 - Initial creation.