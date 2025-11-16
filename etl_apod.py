# scripts/etl_apod.py
import os
import requests
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime

NASA_APOD = "https://api.nasa.gov/planetary/apod?api_key=DEMO_KEY"

def fetch_apod():
    resp = requests.get(NASA_APOD, timeout=30)
    resp.raise_for_status()
    return resp.json()

def transform(json_obj):
    # select interesting fields
    record = {
        "date": json_obj.get("date"),
        "title": json_obj.get("title"),
        "url": json_obj.get("url"),
        "explanation": json_obj.get("explanation")
    }
    df = pd.DataFrame([record])
    # ensure date column type
    df['date'] = pd.to_datetime(df['date']).dt.date
    return df

def save_csv(df, path):
    # append mode but avoid duplicates by date
    if os.path.exists(path):
        existing = pd.read_csv(path, parse_dates=['date'])
        # check for existing date
        if df['date'].iloc[0].astype('datetime64[ns]') in existing['date'].values:
            print("Row for date already exists in CSV; skipping append.")
            return
        df.to_csv(path, index=False, mode='a', header=False)
    else:
        df.to_csv(path, index=False)

def save_to_postgres(df, db_url):
    engine = create_engine(db_url)
    # use if_exists 'append' and rely on primary key constraint to avoid duplicates
    df.to_sql('apod', con=engine, if_exists='append', index=False, method='multi')

def run_etl(csv_path, db_url):
    json_obj = fetch_apod()
    df = transform(json_obj)
    save_csv(df, csv_path)
    save_to_postgres(df, db_url)
    return csv_path

if __name__ == "__main__":
    csv_path = os.environ.get("APOD_CSV_PATH", "/opt/airflow/apod_data/apod_data.csv")
    db_url = os.environ.get("DB_URL", "postgresql+psycopg2://airflow:airflow@postgres:5432/apod_db")
    run_etl(csv_path, db_url)
