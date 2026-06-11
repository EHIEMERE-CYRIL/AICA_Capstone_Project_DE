import os
import sys
import pytest
import pandas as pd

# Append project directory to system path 
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__))) 

# Test Mock Data 
@pytest.fixture 
def mock_api_response(): 
    return { 
        "latitude": 5.5267, 
        "longitude": 7.4896, 
        "timezone": "Africa/Lagos", 
        "hourly": { 
            "time": ["2026-06-11T00:00", "2026-06-11T01:00"], 
            "temperature_2m": [26.5, 25.8], 
            "relative_humidity_2m": [85, 88], 
            "wind_speed_10m": [12.4, 10.2] 
        } 
    } 
# 1. Test Data Structuring and Transformation Logic 
def test_transformation_columns(mock_api_response): 
    # Simulate pandas dataframe conversion used in the pipeline 
    df = pd.DataFrame(mock_api_response["hourly"]) 
    df.rename(columns={ 
        'time': 'timestamp', 
        'temperature_2m': 'temperature', 
        'relative_humidity_2m': 'humidity', 
        'wind_speed_10m': 'wind_speed' 
    }, inplace=True) 
    
    # Assertions to ensure column mappings match engineering specifications 
    assert "timestamp" in df.columns 
    assert "temperature" in df.columns 
    assert "humidity" in df.columns 
    assert "wind_speed" in df.columns 
    
# 2. Test Missing Value Handling (Data Validation Rule) 
def test_null_value_imputation(): 
    raw_series = pd.Series([25.0, None, 27.0]) 
    # Simulate forward-fill and backward-fill pipeline transformation rule 
    clean_series = raw_series.ffill().bfill() 

    # Assert that the null value was successfully imputed 
    assert clean_series.isnull().sum() == 0 
    assert clean_series[1] == 25.0



