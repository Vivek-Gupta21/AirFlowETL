import os
from datetime import datetime, timedelta

from googleapiclient.discovery import build
from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

POSTGRES_CONN_ID = "postgres_localhost"
YOUTUBE_API_SERVICE_NAME = "youtube"
YOUTUBE_API_VERSION = "v3"
YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY")
YOUTUBE_VIDEO_ID = "q8q3OFFfY6c"

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 5, 29),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="youtube_comments_dag",
    default_args=default_args,
    schedule="@daily",
    tags=["youtube"],
    catchup=False,
) as dag:

    @task()
    def extract_youtube_data() -> dict:
        youtube = build(
            YOUTUBE_API_SERVICE_NAME,
            YOUTUBE_API_VERSION,
            developerKey=YOUTUBE_API_KEY,
            cache_discovery=False,
        )
        return (
            youtube.commentThreads()
            .list(
                part="snippet,replies",
                videoId=YOUTUBE_VIDEO_ID,
                maxResults=10,
            )
            .execute()
        )

    @task()
    def transform_youtube_comments(youtube_comments_data: dict) -> list[dict]:
        """Return one dict per comment thread (multiple rows)."""
        if not youtube_comments_data or not youtube_comments_data.get("items"):
            raise ValueError("No YouTube comments returned from extract task")

        rows = []
        for item in youtube_comments_data["items"]:
            snippet = item["snippet"]["topLevelComment"]["snippet"]
            rows.append(
                {
                    "comment_id": item["id"],
                    "video_id": YOUTUBE_VIDEO_ID,
                    "text_original": snippet["textOriginal"],
                    "author_display_name": snippet["authorDisplayName"],
                    "like_count": snippet.get("likeCount", 0),
                    "total_reply_count": item["snippet"].get("totalReplyCount", 0),
                    "published_at": snippet["publishedAt"],
                }
            )
        return rows

    @task()
    def load_youtube_comments(rows: list[dict]) -> int:
        """Insert all transformed rows into Postgres."""
        postgres_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        postgres_conn = postgres_hook.get_conn()
        cursor = postgres_conn.cursor()
        try:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS youtube_comments (
                    id SERIAL PRIMARY KEY,
                    comment_id VARCHAR(64) NOT NULL UNIQUE,
                    video_id VARCHAR(32) NOT NULL,
                    text_original TEXT NOT NULL,
                    author_display_name VARCHAR(255) NOT NULL,
                    like_count INT NOT NULL,
                    total_reply_count INT NOT NULL,
                    published_at TIMESTAMP NOT NULL
                )
            """
            )
            for row in rows:
                cursor.execute(
                    """
                    INSERT INTO youtube_comments (
                        comment_id, video_id, text_original, author_display_name,
                        like_count, total_reply_count, published_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (comment_id) DO NOTHING
                    """,
                    (
                        row["comment_id"],
                        row["video_id"],
                        row["text_original"],
                        row["author_display_name"],
                        row["like_count"],
                        row["total_reply_count"],
                        row["published_at"],
                    ),
                )
            postgres_conn.commit()
        finally:
            cursor.close()
            postgres_conn.close()
        return len(rows)

    youtube_data = extract_youtube_data()
    comment_rows = transform_youtube_comments(youtube_data)
    load_youtube_comments(comment_rows)
