import sqlite3 
import pandas as pd 

# Connect to production database 
conn = sqlite3.connect("data/weather_data.db") 

print("--- SAMPLE OUTPUT: FACT TABLE RECORDS (LIMIT 5) ---") 
fact_df = pd.read_sql_query("SELECT * FROM elt_fact_weather LIMIT 5;", conn) 
print(fact_df.to_string(index=False)) 

print("\n--- SAMPLE OUTPUT: LOCATION DIMENSION ---") 
loc_df = pd.read_sql_query("SELECT * FROM elt_dim_location;", conn) 
print(loc_df.to_string(index=False)) 

print("\n--- SAMPLE OUTPUT: DATE DIMENSION (LIMIT 5) ---") 
date_df = pd.read_sql_query("SELECT * FROM elt_dim_date LIMIT 5;", conn) 
print(date_df.to_string(index=False)) 

conn.close()