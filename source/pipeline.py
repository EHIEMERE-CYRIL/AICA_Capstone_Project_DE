import os
import sys
import logging

# Ensure the source directory is in the Python path for seamless imports
script_dir = os.path.dirname(os.path.abspath(__file__))
if script_dir not in sys.path:
    sys.path.insert(0, script_dir)

# Import the core components from your individual scripts
from extract import extract_weather_data
from transform import transform_weather_data
from load import load_weather_data

# CENTRAL PIPELINE LOGGING CONFIGURATION

LOG_DIR = os.path.abspath(os.path.join(script_dir, "..", "logs"))
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "weather_pipeline.log")

logger = logging.getLogger("__main__")
logger.setLevel(logging.INFO)

# Clear existing handlers to prevent duplicate log messages
if logger.hasHandlers():
    logger.handlers.clear()

file_handler = logging.FileHandler(LOG_FILE)
stream_handler = logging.StreamHandler(sys.stdout)

formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
file_handler.setFormatter(formatter)
stream_handler.setFormatter(formatter)

logger.addHandler(file_handler)
logger.addHandler(stream_handler)

# MASTER RUNNER FUNCTION

def run_etl_pipeline():
    """
    Orchestrates the entire ETL workflow sequentially.
    """
    logger.info("=== ETL PIPELINE EXECUTION STARTED ===")
    
    try:
        # 1. EXTRACT
        logger.info("--- Step 1: Extracting Raw Data ---")
        raw_data = extract_weather_data()
        
        if raw_data is None:
            raise ValueError("Extraction returned no data. Cannot proceed to Transformation.")
        
        # 2. TRANSFORM
        logger.info("--- Step 2: Transforming & Validating Data ---")
        clean_tables = transform_weather_data(raw_data)
        
        # 3. LOAD
        logger.info("--- Step 3: Loading Data Into SQLite ---")
        load_weather_data(clean_tables)
        
        logger.info("=== ETL PIPELINE EXECUTION COMPLETED SUCCESSFULLY ===")
        print("\nPipeline run complete! Check your 'data/' and 'logs/' folders.")

    except Exception as e:
        logger.error(f"[PIPELINE CRITICAL FAILURE]: {e}")
        sys.exit(1)

if __name__ == "__main__":
    run_etl_pipeline()
