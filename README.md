# Weather Data Engineering Capstone Project

This project contains the implementation of both ETL and ELT data pipelines alongside a centralized Star Schema design using data extracted from the Open-Meteo API for Umuahia.

---

# PART A & B: WORKFLOW SUMMARY
* ETL Pipeline (source/pipeline.py): Extracts weather data, runs 10 transformations in Python memory, and loads clean structures into destination tables.

* ELT Pipeline (source/elt_pipeline.py): Extracts raw weather data, loads the uncleaned JSON directly into a staging database table (staging_raw_weather), transforms the staged records inside the pipeline, and loads them into final analytical targets.

---

# PART C: STAR SCHEMA DESIGN

# 1. Table Descriptions
* Fact Table (elt_fact_weather): The central metrics table containing measurable quantitative variables (temperature, humidity, and wind_speed) alongside foreign keys linking to dimensional context.

* Dimension Table (elt_dim_location): Stores geographic metadata, mapping a coordinate-based unique key to the name of the city, Umuahia.

* Dimension Table (elt_dim_date): Handles time intelligence metrics, breaking timestamps down into year, month, day, and day_of_week fields for optimized time-series reporting.

# 2. Schema Architecture Map

        +---------------------------------+ 
        |       elt_dim_date              | 
        +---------------------------------+ 
        | date_id (PK)       [Integer]    | 
        | date               [Text]       | 
        | year               [Integer]    | 
        | month              [Integer]    | 
        | day                [Integer]    | 
        | day_of_week        [Text]       | 
        +---------------------------------+ 
                        | 
                        | 1 
                        | 
                        | Many 
        +---------------------------------+ 
+---------------------------------+ 
        |           elt_fact_weather      | 
|        elt_dim_location          | 
        +---------------------------------+ 
+---------------------------------+ 
        | id (PK)            [Integer]    | 
Many 1  | location_id (PK)   [Text]       | 
        | timestamp          [Text]       |
---------| location_name     [Text]       | 
        | date_id (FK)       [Integer]    | 
+---------------------------------+ 
        | location_id (FK)   [Text]       | 
        | temperature        [Real]       | 
        | humidity           [Real]       | 
        | wind_speed         [Real]       | 
        | hour               [Integer]    | 
        +---------------------------------+

2. Table Descriptions
Fact Table (elt_fact_weather): This is the central table containing the measurable, quantitative metrics extracted from the Open-Meteo API (temperature, humidity, and wind_speed). It also holds keys that link out to context tracking.
Dimension Table (elt_dim_location): Stores geographic metadata. It maps the custom coordinate-based location_id to the specific name of the city, Umuahia.
Dimension Table (elt_dim_date): Handles time intelligence metrics. It breaks down the observation timestamps into structured year, month, day, and day_of_week fields for easy time-series reporting.

3. Relationship and Integrity Explanation
One-to-Many (1:M) Relationships: A single row in a dimension table (such as a specific date or location profile) links to multiple measurement entries inside the fact table.
Foreign Key Constraints: The date_id and location_id fields in elt_fact_weather act as Foreign Keys (FK) referencing the Primary Keys (PK) of their respective dimension tables. This enforces strict referential integrity, making sure no measurement record can exist without a valid date and location.
Storage Optimization: By storing descriptive data (like long location names) only once in a dimension table instead of repeating it for all 168 hourly rows of a weekly forecast, storage footprint is heavily minimized and analytical query executions run much faster.

---

# PART D: AIRFLOW AUTOMATION 

# DAG Execution Screenshot
![Airflow DAG Success Scrreenshot]
(airflow_dag_success(1).png, airflow_dag_success(2).png)

# 1. Task Dependencies and Workflow Architecture 
The automated workflow is engineered as a Directed Acyclic Graph (DAG) that executes daily. The orchestration sequencing uses explicit downstream task routing:
[extract_api_data] >> [transform_and_validate_data] >> [load_database_targets] 

* extract_api_data: Connects directly to the external Open-Meteo API to fetch raw meteorological measurements for Umuahia and caches the payload securely into memory using Airflow XComs. 

* transform_and_validate_data: Executes only upon the successful completion of the extraction phase. It retrieves the raw payload via XCom cross-communication, cleans column typography, validates numbers, sets timestamps, and structures the records into dimension matrices. 

* load_database_targets: The final leaf task that ingests the clean structured tables and pushes them into production SQLite database targets.

# 2. Operational Scheduling 
* Schedule Interval: @daily (Configured to trigger automatically every midnight). 

* Retries: Configured with 2 execution retries and a 5-minute delay gap to resiliently absorb any transient network timeouts without failing the entire operational run.

---

# PART E: SOFTWARE ENGINEERING REQUIREMENTS 

# 1. Structural Architecture & Modularity 
The codebase enforces rigid separation of concerns across production boundaries: 

* source/extract.py: Handles low-level API connection protocols, timeouts, and JSON data extraction. 

* source/transform.py: Implements 10 deterministic cleaning rules, structural data validations, and schema splitting. 

* source/load.py: Manages transactional database connection lifecycles and target table executions.

# 2. Operational Reliability Core 
* Logging Matrix: All pipeline scripts stream structural logs and transaction states into centralized targets (logs/weather_pipeline.log and logs/weather_elt_pipeline.log). 

* Exception Layer: Nested try-except blocks protect runtime stability by capturing connection drops, parsing failures, and transactional SQL errors, executing automated database rollbacks upon abort indicators. 

# 3. Verification & Testing Matrix 
Code quality compliance is verified via 'pytest' automated assertions targeting transformation behaviors and imputation reliability.
![Pytest Success Screenshot]
(pytest_success.png)

---

# PART F: SAMPLE DATABASE OUTPUT
'''text[--- SAMPLE OUTPUT: FACT TABLE RECORDS (LIMIT 5) ---
 id           timestamp  date_id           location_id  temperature  humidity  wind_speed  hour
  1 2026-06-10 00:00:00 20260610 LOC_55184536_74626865         24.1      98.0         3.0     0
  2 2026-06-10 01:00:00 20260610 LOC_55184536_74626865         24.4      96.0         5.2     1
  3 2026-06-10 02:00:00 20260610 LOC_55184536_74626865         24.1      98.0         4.4     2
  4 2026-06-10 03:00:00 20260610 LOC_55184536_74626865         24.0      98.0         2.7     3
  5 2026-06-10 04:00:00 20260610 LOC_55184536_74626865         24.0      98.0         4.0     4

--- SAMPLE OUTPUT: LOCATION DIMENSION ---
          location_id          location_name
LOC_55184536_74626865 Umuahia (Africa/Lagos)

--- SAMPLE OUTPUT: DATE DIMENSION (LIMIT 5) ---
 date_id       date  year  month  day day_of_week
20260610 2026-06-10  2026      6   10   Wednesday
20260611 2026-06-11  2026      6   11    Thursday
20260612 2026-06-12  2026      6   12      Friday
20260613 2026-06-13  2026      6   13    Saturday
20260614 2026-06-14  2026      6   14      Sunday]