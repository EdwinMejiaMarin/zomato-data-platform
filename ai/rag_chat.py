import os
import numpy as np
import pandas as pd
import streamlit as st
import snowflake.connector
from openai import OpenAI
from dotenv import load_dotenv

load_dotenv()
EMBEDDING_MODEL = "gemini-embedding-2"
NEW_REVIEWS = int(os.environ.get("NEW_REVIEWS", "10"))
CHAT_MODEL = os.environ.get("CHAT_MODEL", "gemini-3.5-flash-lite")
TOP_K = 5
CACHE_FILE = "review_embeddings_cache.parquet"

client = OpenAI(
    api_key=os.environ.get("GEMINI_API_KEY"),
    base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
)


def read_reviews_from_snowflake():
    conn = snowflake.connector.connect(
        user=os.environ.get("SNOWFLAKE_USER"),
        password=os.environ.get("SNOWFLAKE_PASSWORD"),
        account=os.environ.get("SNOWFLAKE_ACCOUNT"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "ZOMATO_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "ZOMATO"),
        schema=os.environ.get("SNOWFLAKE_SCHEMA", "AI"),
    )
    query = f"""
        SELECT r.REVIEW_ID, r.RATING, r.COMMENT
        FROM ZOMATO.RAW.REVIEWS r
        WHERE r.COMMENT IS NOT NULL
        LIMIT {NEW_REVIEWS}
    """
    df = conn.cursor().execute(query).fetch_pandas_all()
    conn.close()
    df.columns = [col.lower() for col in df.columns]
    return df


def embed(texts):
    response = client.embeddings.create(
        model=EMBEDDING_MODEL,
        input=texts,
    )
    return [item.embedding for item in response.data]


@st.cache_data()
def load_review():
    if os.path.exists(CACHE_FILE):
        return pd.read_parquet(CACHE_FILE)

    df = read_reviews_from_snowflake()
    df["embedding"] = embed(df["comment"].tolist())
    df.to_parquet(CACHE_FILE)
    return df


def cosine_similarity(vec1, vec2):
    return np.dot(vec1, vec2) / (np.linalg.norm(vec1) * np.linalg.norm(vec2))


def find_similar_reviews(question, df):
    question_vector = embed([question])[0]
    scores = [
        cosine_similarity(question_vector, review_vector)
        for review_vector in df["embedding"]
    ]
    df = df.copy()
    df["score"] = scores
    return df.nlargest(TOP_K, "score")


def ask_llm(question, top_reviews):
    context = ""
    for _, row in top_reviews.iterrows():
        context += f"(Review {row['review_id']}, {row['rating']} stars) {row['comment']}\n"

    system_prompt = (
        "Answer ONLY using the customer reviews provided. "
        "Be concise and do not make up information."
    )
    user_prompt = f"Context:\n{context}\n\nQuestion: {question}"

    response = client.chat.completions.create(
        model=CHAT_MODEL,
        messages=[
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        temperature=0.2,
    )
    return response.choices[0].message.content.strip()


st.title("Chat with Zomato Reviews")
st.caption(f"Searching {NEW_REVIEWS} reviews, answering with {CHAT_MODEL} model")

reviews_df = load_review()

question = st.text_input(
    "Ask a question about the reviews:",
    placeholder="e.g., What are the main complaints about delivery?",
)

if question:
    top_reviews = find_similar_reviews(question, reviews_df)
    answer = ask_llm(question, top_reviews)

    st.markdown("**Answer:**")
    st.write(answer)

    with st.expander("Top reviews used for the answer"):
        st.dataframe(top_reviews[["review_id", "rating", "comment"]], hide_index=True)