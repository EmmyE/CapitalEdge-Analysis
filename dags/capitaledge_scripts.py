import requests
import json
import os
import time
import pandas as pd
import glob
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

# Load variables from the .env file
load_dotenv()

# Access the variables using os.getenv
API_KEY = os.getenv('API_KEY')
DB_USER = os.getenv('DB_USER')
DB_PASSWORD = os.getenv('DB_PASSWORD')
DB_HOST = os.getenv('DB_HOST')
DB_NAME = os.getenv('DB_NAME')
DB_PORT = os.getenv('DB_PORT')

# Database Config
DB_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

# Extraction of raw data to Bronze Layer
def extract_all():
    """Extracts raw JSON for all symbols to the Bronze Layer."""
    symbols = ['IBM', 'AAPL', 'MSFT', 'JPM', 'TSLA']
    os.makedirs('bronze_layer', exist_ok=True)
    
    for symbol in symbols:
        print(f"Extracting raw data for: {symbol}")
        url = f'https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol={symbol}&apikey={API_KEY}'
        response = requests.get(url)
        data = response.json()
        
        file_path = f'bronze_layer/stock_{symbol}.json'
        with open(file_path, 'w') as f:
            json.dump(data, f)
        
        time.sleep(15) # API Rate Limit Compliance
    return "Extraction to Bronze Complete"

# Transformation
def transform_all_to_silver():
    """Transforms Bronze JSON to Silver CSVs."""
    base_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(base_dir)
    bronze_dir = os.path.join(project_root, 'bronze_layer') 
    silver_dir = os.path.join(project_root, 'silver_layer')
    os.makedirs(silver_dir, exist_ok=True)
    bronze_files = glob.glob(os.path.join(bronze_dir, "*.json"))

    if not bronze_files:
        print(f"No files found in {bronze_dir}. Did you run extraction first?")
        return
    
    for json_file in bronze_files:
        file_name = os.path.basename(json_file)
        symbol = file_name.split('_')[1].replace('.json', '').upper()
                
        print(f"Processing symbol: {symbol}")
        with open(json_file, 'r') as f:
            data = json.load(f)
        
        if 'Time Series (Daily)' not in data:
            print(f"Skipping {symbol}: API Limit or Error.")
            continue

        time_series = data['Time Series (Daily)']
        df = pd.DataFrame(time_series).T
        df.columns = [col.split('. ')[1] for col in df.columns]
        df.index = pd.to_datetime(df.index)
        df = df.apply(pd.to_numeric)
        df.index.name = 'date'
        df.reset_index(inplace=True)
        
        output_path = os.path.join(silver_dir, f'stock_{symbol}_daily.csv')
        df.to_csv(output_path, index=False)
        print(f"Successfully saved {symbol} to Silver Layer.")

# Aggregation
def build_gold_layer():
    silver_dir = 'silver_layer'
    silver_files = glob.glob(os.path.join(silver_dir, "stock_*_daily.csv"))

    all_data = []
    for f in silver_files:
        if "LAYER" in f:
            continue
        df = pd.read_csv(f)
        file_symbol = os.path.basename(f).split('_')[1].upper()
        df['symbol'] = file_symbol
        all_data.append(df)

    if not all_data:
        print("No silver files found to build Gold Layer.")
        return

    fact_df = pd.concat(all_data, ignore_index=True)

    # CapitalEdge Value-Add Calculations
    fact_df['daily_price_change'] = fact_df['close'] - fact_df['open']
    fact_df['daily_percent_change'] = (fact_df['daily_price_change'] / fact_df['open']) * 100

    gold_fact_table = fact_df[[
        'date', 'symbol', 'open', 'high', 'low', 'close', 'volume', 
        'daily_price_change', 'daily_percent_change'
    ]]
    
    os.makedirs('Gold_Layer', exist_ok=True)
    gold_path = 'Gold_Layer/gold_fact_market_prices.csv'
    gold_fact_table.to_csv(gold_path, index=False)
    print("Gold Layer Fact Table created and saved.")

def initialize_database():
    """Creates the necessary schema and table if they don't exist."""
    engine = create_engine(DB_URL)
    setup_query = text("""
        CREATE SCHEMA IF NOT EXISTS gold;
        
        CREATE TABLE IF NOT EXISTS gold.fact_market_prices (
            date DATE,
            symbol VARCHAR(10),
            open_price NUMERIC,
            high_price NUMERIC,
            low_price NUMERIC,
            close_price NUMERIC,
            volume BIGINT,
            daily_price_change NUMERIC,
            daily_percent_change NUMERIC,
            PRIMARY KEY (date, symbol)
        );
    """)
    with engine.begin() as conn:
        conn.execute(setup_query)
    print("Database schema and table initialized.")

# Loading
def load_gold_to_postgres():
    """Loads the Gold CSV into the PostgreSQL Database."""
    engine = create_engine(DB_URL)
    gold_csv_path = 'Gold_Layer/gold_fact_market_prices.csv'
    
    if not os.path.exists(gold_csv_path):
        print("Gold CSV not found. Run Gold Layer build first.")
        return

    df = pd.read_csv(gold_csv_path)
    
    # Stage to public schema first
    df.to_sql('stg_gold_market', engine, if_exists='replace', index=False)
    
    with engine.begin() as conn:
        query = text("""
            INSERT INTO gold.fact_market_prices (
                date, symbol, open_price, high_price, low_price, 
                close_price, volume, daily_price_change, daily_percent_change
            )
            SELECT 
                date::DATE, symbol, open, high, low, 
                close, volume, daily_price_change, daily_percent_change 
            FROM stg_gold_market
            ON CONFLICT (date, symbol) DO UPDATE SET
                open_price = EXCLUDED.open_price,
                high_price = EXCLUDED.high_price,
                low_price = EXCLUDED.low_price,
                close_price = EXCLUDED.close_price,
                volume = EXCLUDED.volume,
                daily_price_change = EXCLUDED.daily_price_change,
                daily_percent_change = EXCLUDED.daily_percent_change;
        """)
        conn.execute(query)
    
    print("PostgreSQL synchronization complete.")

# To run the script manually for testing
if __name__ == "__main__":
    initialize_database()
    extract_all()
    transform_all_to_silver()
    build_gold_layer()
    load_gold_to_postgres()