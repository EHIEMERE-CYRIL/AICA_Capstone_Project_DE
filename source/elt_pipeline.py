import os
import sys 
import json 
import sqlite3 
import logging 
import requests 
import pandas as pd 
from requests.exceptions import ConnectionError, Timeout, HTTPError

# CENTRAL LOGGING & DIRECTORY CONFIGURATION

script_dir = os.path.dirname(os.path.abspath(__file__))
LOG_DIR = os.path.abspath(os.path.join(script_dir, "..", "logs"))
DB_PATH = os.path.abspath(os.path.join(script_dir, "..", "data", "weather_data.db"))
os.makedirs(LOG_DIR, exist_ok=True)

logger = logging.getLogger("ELT_Pipeline")
logger.setLevel(logging.INFO)
if logger.hasHandlers():
    logger.handlers.clear()

file_handler = logging.FileHandler(os.path.join(LOG_DIR, "weather_elt_pipeline.log"))
stream_handler = logging.StreamHandler(sys.stdout)
formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
file_handler.setFormatter(formatter)
stream_handler.setFormatter(formatter)
logger.addHandler(file_handler)
logger.addHandler(stream_handler)

# API Setup
API_URL = "https://api.open-meteo.com/v1/forecast"
TARGET_PARAMS = {
    "latitude": 5.5267,
    "longitude": 7.4896,
    "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
    "timezone": "Africa/Lagos"
}

# 1. EXTRACT DATA FROM THE API

def extract_raw_data() -> dict:
    logger.info("ELT STEP 1: Extracting raw data from API...")
    try:
        response = requests.get(API_URL, params=TARGET_PARAMS, timeout=10)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logger.error(f"Extraction failed: {e}")
        raise e

# 2. LOAD THE RAW DATA INTO A STAGING TABLE

def load_into_staging(raw_json: dict, conn: sqlite3.Connection):
    logger.info("ELT STEP 2: Loading uncleaned raw payload into staging table...")
    cursor = conn.cursor()
    
    # Create staging table to hold raw text payload
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS staging_raw_weather (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            raw_payload TEXT NOT NULL
        );
    """)
    
    # Convert raw JSON dict to a string format to dump into database text column
    json_string = json.dumps(raw_json)
    cursor.execute("INSERT INTO staging_raw_weather (raw_payload) VALUES (?);", (json_string,))
    conn.commit()
    logger.info("Raw JSON successfully dumped into 'staging_raw_weather' table.")


# 3. TRANSFORM THE STAGED DATA INSIDE THE PIPELINE

def transform_staged_data(conn: sqlite3.Connection) -> dict:
    logger.info("ELT STEP 3: Fetching data from staging table and running transformations...")
    
    # Query the latest raw payload from staging
    cursor = conn.cursor()
    cursor.execute("SELECT raw_payload FROM staging_raw_weather ORDER BY id DESC LIMIT 1;")
    row = cursor.fetchone()
    
    if not row:
        raise ValueError("Staging area is empty! Cannot transform.")
        
    # Reconstruct JSON dictionary from staging text block
    raw_data = json.loads(row[0])
    
    # Convert hourly parameters array into analytical working dataframe
    df = pd.DataFrame(raw_data["hourly"])
    lat = raw_data.get("latitude")
    lon = raw_data.get("longitude")
    timezone = raw_data.get("timezone", "UTC")

    # Applying standard engineering transformations (Column cleanup, types, derived fields)
    df.columns = df.columns.str.strip().str.lower()
    df.rename(columns={'time': 'timestamp', 'temperature_2m': 'temperature', 'relative_humidity_2m': 'humidity', 'wind_speed_10m': 'wind_speed'}, inplace=True)
    
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    numeric_cols = ['temperature', 'humidity', 'wind_speed']
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')
        
    df.dropna(subset=['timestamp'], inplace=True)
    df[numeric_cols] = df[numeric_cols].ffill().bfill()
    df.drop_duplicates(subset=['timestamp'], keep='first', inplace=True)
    
    # Derived and Location Fields
    df['date'] = df['timestamp'].dt.date
    df['year'] = df['timestamp'].dt.year
    df['month'] = df['timestamp'].dt.month
    df['day'] = df['timestamp'].dt.day
    df['hour'] = df['timestamp'].dt.hour
    df['day_of_week'] = df['timestamp'].dt.day_name()
    
    location_id = f"LOC_{str(lat).replace('.', '')}_{str(lon).replace('.', '')}"
    df['location_id'] = location_id
    df['location_name'] = f"Umuahia ({timezone})"
    df['date_id'] = pd.to_datetime(df['date']).dt.strftime('%Y%m%d').astype(int)

    # Prepare Star Schema Splits
    dim_location = df[['location_id', 'location_name']].drop_duplicates().reset_index(drop=True)
    dim_date = df[['date_id', 'date', 'year', 'month', 'day', 'day_of_week']].drop_duplicates().reset_index(drop=True)
    dim_date['date'] = dim_date['date'].astype(str)
    
    fact_weather = df[['timestamp', 'date_id', 'location_id', 'temperature', 'humidity', 'wind_speed', 'hour']]
    fact_weather['timestamp'] = fact_weather['timestamp'].astype(str)

    logger.info("Staged data successfully transformed and structured into dimension matrices.")
    return {"dim_location": dim_location, "dim_date": dim_date, "fact_weather": fact_weather}


# 4. LOAD THE TRANSFORMED DATA INTO THE FINAL ANALYTICAL TABLES

def load_analytical_tables(tables_dict: dict, conn: sqlite3.Connection):
    logger.info("ELT STEP 4: Loading clean structural results into analytical star schema targets...")
    cursor = conn.cursor()
    
    # Create final production targets if they do not exist yet
    cursor.execute("CREATE TABLE IF NOT EXISTS elt_dim_location (location_id TEXT PRIMARY KEY, location_name TEXT);")
    cursor.execute("CREATE TABLE IF NOT EXISTS elt_dim_date (date_id INTEGER PRIMARY KEY, date TEXT, year INTEGER, month INTEGER, day INTEGER, day_of_week TEXT);")
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS elt_fact_weather (
            id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT, date_id INTEGER, location_id TEXT,
            temperature REAL, humidity REAL, wind_speed REAL, hour INTEGER,
            FOREIGN KEY(date_id) REFERENCES elt_dim_date(date_id), FOREIGN KEY(location_id) REFERENCES elt_dim_location(location_id)
        );
    """)
    conn.commit()

    # Append data cleanly using upsert strategies
    for _, r in tables_dict["dim_location"].iterrows():
        cursor.execute("INSERT OR IGNORE INTO elt_dim_location VALUES (?,?);", (r['location_id'], r['location_name']))
    for _, r in tables_dict["dim_date"].iterrows():
        cursor.execute("INSERT OR IGNORE INTO elt_dim_date VALUES (?,?,?,?,?,?);", (r['date_id'], r['date'], r['year'], r['month'], r['day'], r['day_of_week']))
        
    tables_dict["fact_weather"].to_sql("elt_fact_weather", conn, if_exists="append", index=False)
    conn.commit()
    logger.info("Analytical production warehouse targets successfully loaded.")


# MASTER PIPELINE ORCHESTRATION RUNNER

def run_elt_pipeline():
    logger.info("=== ELT PIPELINE WORKFLOW INITIALIZED ===")
    conn = None
    try:
        # Establish DB connection for staging and final loading
        conn = sqlite3.connect(DB_PATH)
        
        # Step 1: Extract
        raw_json = extract_raw_data()
        
        # Step 2: Load Raw into Staging
        load_into_staging(raw_json, conn)
        
        # Step 3: Transform Staged Data
        clean_data_dict = transform_staged_data(conn)
        
        # Step 4: Load Transformed Data into Production Tables
        load_analytical_tables(clean_data_dict, conn)
        
        logger.info("=== ELT PIPELINE EXECUTION COMPLETELY SUCCESSFUL ===")
        print("\n ELT Workflow successfully completed! Staging and analytical targets updated.")
        
    except Exception as e:
        logger.error(f"ELT Pipeline broken down at process runtime: {e}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    run_elt_pipeline()
