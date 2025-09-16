from airflow import DAG
from datetime import timedelta, datetime
from airflow.providers.http.sensors.http import HttpSensor
import json
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
import pandas as pd
import os
import boto3
import io


# ----------------- Helper Function -----------------
def kelvin_to_fahrenheit(temp_in_kelvin):
    return (temp_in_kelvin - 273.15) * (9 / 5) + 32


def transform_load_data(task_instance):
    data = task_instance.xcom_pull(task_ids="extract_weather_data")
    if not data:
        raise ValueError("❌ No data received from extract_weather_data. Check API or XCom push.")

    # Defensive access
    city = data.get("name", "Unknown")
    weather_description = data.get("weather", [{}])[0].get("description", "N/A")
    main_data = data.get("main", {})
    wind_data = data.get("wind", {})
    sys_data = data.get("sys", {})

    temp_fahrenheit = kelvin_to_fahrenheit(main_data.get("temp", 0))
    feels_like_fahrenheit = kelvin_to_fahrenheit(main_data.get("feels_like", 0))
    min_temp_fahrenheit = kelvin_to_fahrenheit(main_data.get("temp_min", 0))
    max_temp_fahrenheit = kelvin_to_fahrenheit(main_data.get("temp_max", 0))

    pressure = main_data.get("pressure", 0)
    humidity = main_data.get("humidity", 0)
    wind_speed = wind_data.get("speed", 0)

    timestamp = data.get("dt", 0) + data.get("timezone", 0)
    sunrise = sys_data.get("sunrise", 0) + data.get("timezone", 0)
    sunset = sys_data.get("sunset", 0) + data.get("timezone", 0)

    time_of_record = datetime.utcfromtimestamp(timestamp) if timestamp else None
    sunrise_time = datetime.utcfromtimestamp(sunrise) if sunrise else None
    sunset_time = datetime.utcfromtimestamp(sunset) if sunset else None

    transformed_data = {
        "City": city,
        "Description": weather_description,
        "Temperature (F)": temp_fahrenheit,
        "Feels Like (F)": feels_like_fahrenheit,
        "Minimum Temp (F)": min_temp_fahrenheit,
        "Maximum Temp (F)": max_temp_fahrenheit,
        "Pressure": pressure,
        "Humidity": humidity,
        "Wind Speed": wind_speed,
        "Time of Record": time_of_record,
        "Sunrise (Local Time)": sunrise_time,
        "Sunset (Local Time)": sunset_time,
    }

    df_data = pd.DataFrame([transformed_data])

    # ---- Save directly to S3 ----
    now = datetime.now()
    dt_string = now.strftime("%d%m%Y%H%M%S")
    filename = f"current_weather_data_pune_{dt_string}.csv"

    # Convert DataFrame to CSV in memory
    csv_buffer = io.StringIO()
    df_data.to_csv(csv_buffer, index=False)

    s3 = boto3.client("s3")
    bucket_name = "my-weather-data-bucket-2025-kedar"
    s3_key = f"weather_data/{filename}"

    s3.put_object(Bucket=bucket_name, Key=s3_key, Body=csv_buffer.getvalue())

    print(f"✅ CSV uploaded directly to S3: s3://{bucket_name}/{s3_key}")


# ----------------- DAG Default Args -----------------
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 9, 10),  # backfill safe date
    'email': ['fulsawangekedar@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}


# ----------------- DAG Definition -----------------
with DAG(
    'weather_dag',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False
) as dag:

    # Check if API is reachable
    is_weather_api_ready = HttpSensor(
        task_id='is_weather_api_ready',
        http_conn_id='weathermap_api',
        endpoint='/data/2.5/weather?q=Pune&APPID=YOUR_API_KEY',
        poke_interval=30,
        timeout=300
    )

    # Extract data
    extract_weather_data = SimpleHttpOperator(
        task_id='extract_weather_data',
        http_conn_id='weathermap_api',
        endpoint='/data/2.5/weather?q=Pune&APPID=YOUR_API_KEY',
        method='GET',
        response_filter=lambda r: json.loads(r.text) if r.status_code == 200 else None,
        log_response=True,
        do_xcom_push=True  # ensure data is stored in XCom
    )

    # Transform + Load
    transform_load_weather_data = PythonOperator(
        task_id='transform_load_weather_data',
        python_callable=transform_load_data
    )

    # DAG task flow
    is_weather_api_ready >> extract_weather_data >> transform_load_weather_data
