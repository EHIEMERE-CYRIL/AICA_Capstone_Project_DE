import os
import sys
import sqlite3
import logging
import pandas as pd

# Set up logging connection to match your pipeline
logger = logging.getLogger("__main__")

# Dynamically set the absolute path to save the database file inside the data folder
DB_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data", "weather_data.db"))

def load_weather_data(tables_dict: dict):
    """
    Establishes a database connection, creates tables if they do not exist, 
    and appends data safely into fact and dimension tables with full error handling.
    """
    conn = None
    try:
        # Create data folder if it doesn't exist
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    
        # ESTABLISH A DATABASE CONNECTION
        
        logger.info(f"Connecting to database at: {DB_PATH}")
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()

        # Enforce foreign key constraints in SQLite
        cursor.execute("PRAGMA foreign_keys = ON;")

        # CREATE TABLES IF THEY DO NOT EXIST (Star Schema DDL)
        
        logger.info("Initializing database table configurations...")
        
        # 1. Location Dimension Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_location (
                location_id TEXT PRIMARY KEY,
                location_name TEXT NOT NULL
            );
        """)

        # 2. Date Dimension Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dim_date (
                date_id INTEGER PRIMARY KEY,
                date TEXT NOT NULL,
                year INTEGER NOT NULL,
                month INTEGER NOT NULL,
                day INTEGER NOT NULL,
                day_of_week TEXT NOT NULL
            );
        """)

        # 3. Weather Fact Table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS fact_weather (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                date_id INTEGER NOT NULL,
                location_id TEXT NOT NULL,
                temperature REAL,
                humidity REAL,
                wind_speed REAL,
                hour INTEGER,
                FOREIGN KEY (date_id) REFERENCES dim_date(date_id),
                FOREIGN KEY (location_id) REFERENCES dim_location(location_id)
            );
        """)
        conn.commit()

        # LOAD DATA INTO FACT AND DIMENSION TABLES
    
        logger.info("Injecting transformed records into database...")

        # 1. Load dim_location (Ignore if duplicate location_id already exists)
        for _, row in tables_dict["dim_location"].iterrows():
            cursor.execute("""
                INSERT OR IGNORE INTO dim_location (location_id, location_name)
                VALUES (?, ?);
            """, (row['location_id'], row['location_name']))

        # 2. Load dim_date (Ignore if duplicate date_id already exists)
        for _, row in tables_dict["dim_date"].iterrows():
            cursor.execute("""
                INSERT OR IGNORE INTO dim_date (date_id, date, year, month, day, day_of_week)
                VALUES (?, ?, ?, ?, ?, ?);
            """, (row['date_id'], row['date'], row['year'], row['month'], row['day'], row['day_of_week']))

        # 3. Load fact_weather (Append new tracking metrics)
        tables_dict["fact_weather"].to_sql(
            name="fact_weather", 
            con=conn, 
            if_exists="append", 
            index=False
        )

        conn.commit()
        # Log successful loads
        logger.info("Data load operation executed successfully into all destination targets!")

    # HANDLE DATABASE AND DATA LOADING ERRORS

    except sqlite3.OperationalError as op_err:
        logger.error(f"Database operational structure mismatch error: {op_err}")
        if conn:
            conn.rollback()
        sys.exit(1)
        
    except sqlite3.Error as sql_err:
        logger.error(f"Database connection or integrity error occurred: {sql_err}")
        if conn:
            conn.rollback()
        sys.exit(1)
        
    except Exception as err:
        logger.error(f"An unexpected systematic loading failure occurred: {err}")
        if conn:
            conn.rollback()
        sys.exit(1)
        
    # Always close database sessions safely
    finally:
        if conn:
            conn.close()
            logger.info("Database connection closed cleanly.")
