from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
import googleapiclient.discovery
import os

# Latitude and longitude of Gurgaon, India
LATITUDE = 28.4595
LONGITUDE = 77.0205

POSTGRES_CONN_ID = 'postgres_localhost'
API_CONN_ID = 'open_meteo_api'
YOUTUBE_API_SERVICE_ID = "youtube"
YOUTUBE_API_VERSION = "v3"
YOUTUBE_API_KEY = "AIzaSyBwGfGrVkLsIkJ4Z3ZmXKzTKu_lcosrnTM"
YOUTUBE_VIDEO_ID = "q8q3OFFfY6c"

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 5, 29),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}
# Disable OAuthlib's HTTPS verification when running locally.
# *DO NOT* leave this option enabled in production.
os.environ["OAUTHLIB_INSECURE_TRANSPORT"] = "1"



with DAG(
    dag_id='etl_weather',
    default_args=default_args,
    schedule='@daily',
    tags=['weather'],
    catchup=False,
) as dag:

    @task()
    def extract_weather_data():
        """Extract weather data from the Open-Meteo API."""
        http_hook = HttpHook(method='GET', http_conn_id=API_CONN_ID)
        response = http_hook.get_conn().get(
            'https://api.open-meteo.com/v1/forecast',
            params={
                'latitude': LATITUDE,
                'longitude': LONGITUDE,
                'current_weather': 'true',
            },
        )
        response.raise_for_status()
        return response.json()


    @task()
    def extract_youtube_data():
        youtube = googleapiclient.discovery.build(YOUTUBE_API_SERVICE_ID, YOUTUBE_API_VERSION, developerKey = YOUTUBE_API_KEY)
        comment_request = youtube.commentThreads().list(part="snippet, replies",videoId="q8q3OFFfY6c")
        comment_response = comment_request.execute()
        return comment_response
    
    @task()
    def transform_weather_data(weather_data: dict):
        """Transform API response into a flat record for loading."""
        if not weather_data:
            raise ValueError('No weather data returned from extract task')

        current_weather = weather_data['current_weather']
        return {
            'latitude': weather_data['latitude'],
            'longitude': weather_data['longitude'],
            'temperature': current_weather['temperature'],
            'windspeed': current_weather['windspeed'],
            'winddirection': current_weather['winddirection'],
            'weathercode': current_weather['weathercode'],
            'time': current_weather['time'],
        }

    @task()
    def load_weather_data(transformed_data: dict):
        """Load weather data into Postgres."""
        postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        postgres_conn = postgres_hook.get_conn()
        cursor = postgres_conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS weather_data (
                    id SERIAL PRIMARY KEY,
                    latitude FLOAT NOT NULL,
                    longitude FLOAT NOT NULL,
                    temperature FLOAT NOT NULL,
                    windspeed FLOAT NOT NULL,
                    winddirection FLOAT NOT NULL,
                    weathercode INT NOT NULL,
                    time TIMESTAMP NOT NULL
                )
            """)
            cursor.execute(
                """
                INSERT INTO weather_data (
                    latitude, longitude, temperature, windspeed,
                    winddirection, weathercode, time
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    transformed_data['latitude'],
                    transformed_data['longitude'],
                    transformed_data['temperature'],
                    transformed_data['windspeed'],
                    transformed_data['winddirection'],
                    transformed_data['weathercode'],
                    transformed_data['time'],
                ),
            )
            postgres_conn.commit()
        finally:
            cursor.close()
            postgres_conn.close()

    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)
