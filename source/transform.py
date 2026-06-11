import logging
import pandas as pd
import numpy as np

# Set up logging connection to match the extraction file
logger = logging.getLogger("__main__")

def transform_weather_data(raw_json: dict) -> dict:
    """
    Performs the 10 required transformations and validations on raw Open-Meteo API data.
    Prepares separate DataFrames ready for the Star Schema design
    """
    logger.info("Starting data transformation and validation process.")

    # 9. VALIDATE THAT REQUIRED COLUMNS ARE PRESENT

    if "hourly" not in raw_json or "time" not in raw_json["hourly"]:
        raise KeyError("Validation Failed: Missing critical 'hourly' or 'time' data in API response.")
    
    # Extract metadata for location details
    lat = raw_json.get("latitude")
    lon = raw_json.get("longitude")
    timezone = raw_json.get("timezone", "UTC")

    # Load hourly data arrays into a Pandas DataFrame
    hourly_data = raw_json["hourly"]
    df = pd.DataFrame(hourly_data)

    # 1. CLEAN COLUMN NAMES
    df.columns = df.columns.str.strip().str.lower()
    df.rename(columns={
        'time': 'timestamp',
        'temperature_2m': 'temperature',
        'relative_humidity_2m': 'humidity',
        'wind_speed_10m': 'wind_speed'
    }, inplace=True)

    # 2. CONVERT DATE AND TIMESTAMP FIELDS TO PROPER DATETIME FORMATS
    df['timestamp'] = pd.to_datetime(df['timestamp'])

    # 3. CONVERT NUMERIC FIELDS TO APPRIOPRIATE DATA TYPES
    numeric_cols = ['temperature', 'humidity', 'wind_speed']
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')

    # 4. HANDLE MISSING VALUES IN IMPORTANT FIELDS

    # Drop rows if the critical timestamp field is missing
    df.dropna(subset=['timestamp'], inplace=True)

    # Fill minor missing measurements using forward-fill/backward-fill
    df[numeric_cols] = df[numeric_cols].ffill().bfill()

    # 5. REMOVE DUPLICATE RECORDS IF ANY
    initial_count = len(df)
    df.drop_duplicates(subset=['timestamp'], keep='first', inplace=True)
    if len(df) < initial_count:
        logger.warning(f"Removed {initial_count - len(df)} duplicate records based on timestamp.")

    # 6. VALIDATE WEATHER MEASUREMENTS

    # Flag extreme, unrealistic outliers and smooth them out
    df.loc[(df['temperature'] > 60) | (df['temperature'] < -60), 'temperature' ]= np.nan
    df.loc[(df['humidity'] > 100) | (df['humidity'] < 0), 'humidity' ]= np.nan
    df.loc[(df['wind_speed'] < 0), 'wind_speed' ]= np.nan
    df[numeric_cols] = df[numeric_cols].ffill().bfill()

    # 7. CREATE DERIVED FIELDS WHERE NECESSARY

    df['date'] = df['timestamp'].dt.date
    df['year'] = df['timestamp'].dt.year
    df['month'] = df['timestamp'].dt.month
    df['day'] = df['timestamp'].dt.day
    df['hour'] = df['timestamp'].dt.hour
    df['day_of_week'] = df['timestamp'].dt.day_name()
 
    # 8. STANDARDIZE LOCATION NAMES
    
    # Create a unique alphanumeric string ID for the coordinate profile
    location_id = f"LOC_{str(lat).replace('.', '')}_{str(lon).replace('.', '')}"
    df['location_id'] = location_id
    df['location_name'] = f"Umuahia ({timezone})"

    # 10. PREPARE THE DATA FOR LOADING INTO FACT AND DIMENSION TABLES

    # Create unique integer surrogate keys for the dates (e.g., 20260610)
    df['date_id'] = pd.to_datetime(df['date']).dt.strftime('%Y%m%d').astype(int)

    # Separate into Star Schema component tables (Using exact lowercase columns)
    dim_location = df[['location_id', 'location_name']].drop_duplicates().reset_index(drop=True)
    dim_date = df[['date_id', 'date', 'year', 'month', 'day', 'day_of_week']].drop_duplicates().reset_index(drop=True)

    # Cast date series to clean strings to prevent database format conflicts 
    dim_date['date'] = dim_date['date'].astype(str)

    fact_weather = df[['timestamp', 'date_id', 'location_id', 'temperature', 'humidity', 'wind_speed', 'hour']]
    fact_weather['timestamp'] = fact_weather['timestamp'].astype(str)

    logger.info("Data trnasformation and dimension mapping completed successfully.")

    return {
        "dim_location": dim_location,
        "dim_date": dim_date,
        "fact_weather": fact_weather
    }