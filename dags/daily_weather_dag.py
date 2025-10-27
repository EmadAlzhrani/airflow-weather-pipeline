from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import requests
from sqlalchemy import create_engine
import pandas as pd

def extract(**kwargs):

    jsons = {}

    cities = {
    "Riyadh": (24.7136, 46.6753),
    "Jeddah": (21.5433, 39.1728),
    "Dammam": (26.4207, 50.0888),
    "AlBaha": (20.0129, 41.4677)
}
    
    for city, (lat, lon) in cities.items():
        response = requests.get(f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,windspeed_10m_max,sunshine_duration&timezone=Asia/Riyadh")
        jsons[city] = response.json()
        
    return jsons

def transform(**kwargs):
    ti = kwargs['ti']
    jsons = ti.xcom_pull(task_ids='extract')

    cities = []
    for city, data in jsons.items():
        city_data = pd.DataFrame(data['daily'])

        city_data['city'] = city
        city_data['latitude'] = data['latitude']
        city_data['longitude'] = data['longitude']

        cities.append(city_data.head(1))  # Select only the first row for daily data

    result_df = pd.concat(cities, ignore_index=True)

    result_df = result_df.rename(columns={
    'time': 'record_date',
    'temperature_2m_max': 'temp_max',
    'temperature_2m_min': 'temp_min',
    'precipitation_sum': 'precipitation',
    'windspeed_10m_max': 'windspeed_max'
    })

    result_df = result_df[['city', 'latitude', 'longitude', 'record_date', 'temp_max', 'temp_min',
         'precipitation', 'windspeed_max', 'sunshine_duration']]

    return result_df.to_json()



def load(**kwargs):
    ti = kwargs['ti']
    result_json = ti.xcom_pull(task_ids='transform')
    result_df = pd.read_json(result_json)

    engine = create_engine(os.getenv("WEATHER_DB_URI"))

    result_df.to_sql('weather_data', con=engine, if_exists='append', index=False)



with DAG(
    dag_id='daily_weather_dag',
    default_args={
        'owner': 'Emad',
        'start_date': datetime(2025, 10, 23),
        'retry_delay': timedelta(minutes=5),
    },
    schedule='0 6 * * *',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract',
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id='load',
        python_callable=load
    )

    extract_task >> transform_task >> load_task