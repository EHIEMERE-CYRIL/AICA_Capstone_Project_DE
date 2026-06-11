import os
import sys
import logging
import requests
from requests.exceptions import ConnectionError, Timeout, HTTPError

# CENTRAL CONFIGURATION 

API_URL = "https://api.open-meteo.com/v1/forecast"

# Target Coordinates (Default: Umuahia, Nigeria)
TARGET_PARAMS = {
    "latitude": 5.5267,
    "longitude": 7.4896,
    "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
    "timezone": "Africa/Lagos" # Updates timezone to local time
}

# LOGGING CONFIGURATION 

#Ensures logs are saved cleanly to the logs folder and displayed on screen
LOG_DIR = os.path.join(os.path.dirname(__file__), "..", "logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "weather_pipeline.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
logging.FileHandler("LOG_FILE"), logging.StreamHandler(sys.stdout)
    ]
)

# EXTRACTION FUNCTION

def extract_weather_data() -> dict:
    """
    Extracts weather data from the Open-Meteo API using config.py parameters.
    Handles connection errors, timeouts, and validates responses structurally.
    """
    try:
        logging.info(f"Initiating connection to API: {API_URL}")
        logging.info(F"Targetting Location Coordinates: Lat {TARGET_PARAMS.get('latitude')}, Lon {TARGET_PARAMS.get('longitude')}")

        # Retrieve data using Python requests with a 10-seconfd timeout
        response = requests.get(API_URL, params=TARGET_PARAMS, timeout=10)

        # Validate API response status codes(Raises HTTPError for 4xx or 5xx)
        response.raise_for_status()

        # Parse JSON payload
        data = response.json()

        # Validate that required keys are present in the response
        if "hourly" not in data or "time" not in data["hourly"]:
            raise ValueError("Invalid API Response: Required 'hourly'payload structured data is missing.")
        
        logging.info("Extraction completed successfully. API response verified and parsed.")
        return data
    
    # ERROR HANDLING

    except HTTPError as http_err:
        logging.error(f"HTTP error occurred: {http_err}")
        raise http_err
    except ConnectionError as conn_err:
        logging.error(f"Connection error occurred: {conn_err}")
        raise conn_err
    except Timeout as timeout_err:
        logging.error(f"The API request timed out: {timeout_err}")
        raise timeout_err
    except ValueError as val_err:
        logging.error(f"Data validation failed: {val_err}")
        raise val_err
    except Exception as err:
        logging.error(f"An unexpected error occurred during extraction: {err}")
        raise err


# EXECUTION TEST RUN 

if __name__ == "__main__":
    raw_data = extract_weather_data()
    print("\n--- Test Run Successful! ---")
    print(f"Extracted {len(raw_data['hourly'] ['time'])} hours of weather data forecast metrics")
                      


