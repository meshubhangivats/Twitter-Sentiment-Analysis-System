import sys
import time

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, ".")
import config
from storage.db import TweetDatabase

# Page config
st.set_page_config(
    page_title="Twitter Sentiment Analysis",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Initialize database connection
@st.cache_resource
def get_db():
    return TweetDatabase()


db = get_db()

# Sidebar filters
st.sidebar.title("Filters")
time_window = st.sidebar.slider(
    "Time Window (minutes)", min_value=5, max_value=120,
    value=config.DASHBOARD_DEFAULT_WINDOW, step=5,
)
topic_filter = st.sidebar.multiselect(
    "Topics", ["tech", "sports", "politics", "entertainment", "weather"],
    default=["tech", "sports", "politics", "entertainment", "weather"],
)
sentiment_filter = st.sidebar.multiselect(
    "Sentiment", ["positive", "negative", "neutral"],
    default=["positive", "negative", "neutral"],
)

# Header
st.title("Real-Time Twitter Sentiment Analysis")
st.markdown("---")

# Metrics row
col1, col2, col3, col4 = st.columns(4)

total_tweets = db.get_total_count()
throughput_data = db.get_throughput_stats(minutes=time_window)
current_throughput = throughput_data[-1]["count"] if throughput_data else 0
sentiment_dist = db.get_sentiment_distribution(minutes=time_window)

with col1:
    st.metric("Total Tweets Processed", f"{total_tweets:,}")
with col2:
    st.metric("Current Rate (tweets/min)", f"{current_throughput}")
with col3:
    positive_pct = sentiment_dist.get("positive", 0)
    total_in_window = sum(sentiment_dist.values()) if sentiment_dist else 1
    st.metric("Positive Sentiment", f"{positive_pct / total_in_window * 100:.1f}%")
with col4:
    negative_pct = sentiment_dist.get("negative", 0)
    st.metric("Negative Sentiment", f"{negative_pct / total_in_window * 100:.1f}%")

st.markdown("---")

# Row 1: Sentiment Distribution + Sentiment Over Time
row1_col1, row1_col2 = st.columns(2)

with row1_col1:
    st.subheader("Sentiment Distribution")
    if sentiment_dist:
        colors = {"positive": "#2ecc71", "negative": "#e74c3c", "neutral": "#95a5a6"}
        fig_pie = px.pie(
            names=list(sentiment_dist.keys()),
            values=list(sentiment_dist.values()),
            color=list(sentiment_dist.keys()),
            color_discrete_map=colors,
            hole=0.4,
        )
        fig_pie.update_layout(margin=dict(t=20, b=20, l=20, r=20), height=350)
        st.plotly_chart(fig_pie, use_container_width=True)
    else:
        st.info("Waiting for data...")

with row1_col2:
    st.subheader("Sentiment Over Time")
    time_data = db.get_sentiment_over_time(minutes=time_window)
    if time_data:
        df_time = pd.DataFrame(time_data)
        fig_line = px.line(
            df_time,
            x="time_bucket",
            y="count",
            color="sentiment_label",
            color_discrete_map={"positive": "#2ecc71", "negative": "#e74c3c", "neutral": "#95a5a6"},
            labels={"time_bucket": "Time", "count": "Tweet Count", "sentiment_label": "Sentiment"},
        )
        fig_line.update_layout(
            margin=dict(t=20, b=20, l=20, r=20),
            height=350,
            xaxis_title="",
            legend=dict(orientation="h", yanchor="bottom", y=1.02),
        )
        st.plotly_chart(fig_line, use_container_width=True)
    else:
        st.info("Waiting for data...")

# Row 2: Throughput + Top Hashtags
row2_col1, row2_col2 = st.columns(2)

with row2_col1:
    st.subheader("Throughput (tweets/min)")
    if throughput_data:
        df_throughput = pd.DataFrame(throughput_data)
        fig_bar = px.bar(
            df_throughput,
            x="time_bucket",
            y="count",
            color_discrete_sequence=["#3498db"],
            labels={"time_bucket": "Time", "count": "Tweets"},
        )
        fig_bar.update_layout(
            margin=dict(t=20, b=20, l=20, r=20),
            height=350,
            xaxis_title="",
            showlegend=False,
        )
        st.plotly_chart(fig_bar, use_container_width=True)
    else:
        st.info("Waiting for data...")

with row2_col2:
    st.subheader("Top Hashtags")
    top_terms = db.get_top_terms(minutes=time_window, n=10)
    if top_terms:
        terms_df = pd.DataFrame(top_terms, columns=["hashtag", "count"])
        fig_hashtags = px.bar(
            terms_df,
            x="count",
            y="hashtag",
            orientation="h",
            color_discrete_sequence=["#9b59b6"],
            labels={"count": "Frequency", "hashtag": ""},
        )
        fig_hashtags.update_layout(
            margin=dict(t=20, b=20, l=20, r=20),
            height=350,
            yaxis=dict(categoryorder="total ascending"),
            showlegend=False,
        )
        st.plotly_chart(fig_hashtags, use_container_width=True)
    else:
        st.info("Waiting for data...")

# Row 3: Topic Distribution
st.subheader("Topic Distribution")
topic_dist = db.get_topic_distribution(minutes=time_window)
if topic_dist:
    fig_topics = px.bar(
        x=list(topic_dist.keys()),
        y=list(topic_dist.values()),
        color=list(topic_dist.keys()),
        color_discrete_sequence=px.colors.qualitative.Set2,
        labels={"x": "Topic", "y": "Count"},
    )
    fig_topics.update_layout(
        margin=dict(t=20, b=20, l=20, r=20),
        height=250,
        showlegend=False,
    )
    st.plotly_chart(fig_topics, use_container_width=True)
else:
    st.info("Waiting for data...")

# Row 4: Recent Tweets Table
st.markdown("---")
st.subheader("Recent Tweets")

recent_tweets = db.get_recent_tweets(limit=20)
if recent_tweets:
    df_tweets = pd.DataFrame(recent_tweets)

    # Apply filters
    if topic_filter:
        df_tweets = df_tweets[df_tweets["topic"].isin(topic_filter)]
    if sentiment_filter:
        df_tweets = df_tweets[df_tweets["sentiment_label"].isin(sentiment_filter)]

    if not df_tweets.empty:
        display_cols = ["username", "text", "topic", "sentiment_label", "combined_score", "created_at"]
        display_df = df_tweets[display_cols].copy()
        display_df.columns = ["User", "Tweet", "Topic", "Sentiment", "Score", "Time"]
        display_df["Score"] = display_df["Score"].round(3)

        def color_sentiment(val):
            colors = {"positive": "background-color: #d4edda", "negative": "background-color: #f8d7da", "neutral": "background-color: #e2e3e5"}
            return colors.get(val, "")

        styled = display_df.style.map(color_sentiment, subset=["Sentiment"])
        st.dataframe(styled, use_container_width=True, height=400)
    else:
        st.info("No tweets match current filters.")
else:
    st.info("Waiting for data...")

# Auto-refresh
time.sleep(config.DASHBOARD_REFRESH_INTERVAL)
st.rerun()
