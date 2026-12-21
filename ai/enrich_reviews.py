import os
import json
import snowflake.connector
from openai import OpenAI
from dotenv import load_dotenv

load_dotenv()

MODEL = "gemini-3.5-flash-lite"  # (antes "gpt-4o-mini")
SAMPLE_N = int(os.environ.get("SAMPLE_N", "10"))
TOPICS = ["food quality", "delivery", "packaging", "pricing", "other"]

client = OpenAI(
    api_key=os.environ.get("GEMINI_API_KEY"),
    base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
)
SYSTEM_PROMPT = f"""
You classify customer reviews for a food delivery app.

For the review you are given, return:
- sentiment_label: one of "positive", "negative", or "neutral"
- sentiment_score: a float between -1 and 1, where -1 is very negative, 0 is neutral, and 1 is very positive
- topic: one of {TOPICS}
- key_issue: a short description of the main issue or praise in the review, if any. If none, return "none".

Reply as JSON with the following format:
{{
    "sentiment_label": "<sentiment_label>",
    "sentiment_score": <sentiment_score>,
    "topic": "<topic>",
    "key_issue": "<key_issue>"
}}
"""


def get_connection():
    return snowflake.connector.connect(
        user=os.environ.get("SNOWFLAKE_USER"),
        password=os.environ.get("SNOWFLAKE_PASSWORD"),
        account=os.environ.get("SNOWFLAKE_ACCOUNT"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "ZOMATO_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "ZOMATO"),
        schema=os.environ.get("SNOWFLAKE_SCHEMA", "AI"),
    )


def create_output_table(cursor):
    cursor.execute("CREATE SCHEMA IF NOT EXISTS ZOMATO.AI")
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS ZOMATO.AI.ENRICHED_REVIEWS (
            review_id STRING,
            sentiment_label STRING,
            sentiment_score FLOAT,
            topic STRING,
            key_issue STRING,
            model STRING,
            enriched_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)


def get_reviews_to_enrich(cursor):
    cursor.execute(f"""
        SELECT review_id, COMMENT
        FROM ZOMATO.RAW.REVIEWS
        WHERE review_id NOT IN (SELECT review_id FROM ZOMATO.AI.ENRICHED_REVIEWS)
        ORDER BY RANDOM()
        LIMIT {SAMPLE_N}
    """)
    return cursor.fetchall()


def classify_review(comment):
    response = client.chat.completions.create(
        model=MODEL,
        temperature=0,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": comment or ""},
        ],
    )
    answer = response.choices[0].message.content
    return json.loads(answer)


def save_results(cursor, results):
    cursor.executemany(
        """
        INSERT INTO ZOMATO.AI.ENRICHED_REVIEWS
            (review_id, sentiment_label, sentiment_score, topic, key_issue, model)
        VALUES
            (%(review_id)s, %(sentiment_label)s, %(sentiment_score)s, %(topic)s, %(key_issue)s, %(model)s)
        """,
        results,
    )


def main():
    conn = get_connection()
    cursor = conn.cursor()

    create_output_table(cursor)
    reviews = get_reviews_to_enrich(cursor)

    if len(reviews) == 0:
        print("No new reviews to enrich.")
        cursor.close()
        conn.close()
        return

    print(f"Enriching {len(reviews)} reviews...")

    results = []
    for review_id, comment in reviews:
        try:
            labels = classify_review(comment)
            results.append({
                "review_id": review_id,
                "sentiment_label": labels["sentiment_label"],
                "sentiment_score": labels["sentiment_score"],
                "topic": labels["topic"],
                "key_issue": labels["key_issue"],
                "model": MODEL,
            })
        except Exception as e:
            print(f"Error enriching review {review_id}: {e}")

    if results:
        save_results(cursor, results)
        conn.commit()
        print(f"Saved {len(results)} enriched reviews.")
    else:
        print("No reviews were enriched.")

    cursor.close()
    conn.close()


if __name__ == "__main__":
    main()