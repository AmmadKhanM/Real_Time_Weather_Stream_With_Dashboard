import streamlit as st
import psycopg2
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta
import time
import os
from streamlit_autorefresh import st_autorefresh

st.set_page_config(
    page_title="Real-Time Weather Dashboard",
    layout="wide",
    initial_sidebar_state="expanded",
)

DB_HOST = os.getenv("POSTGRES_HOST", "postgres")
DB_PORT = os.getenv("POSTGRES_PORT", "5432")
DB_NAME = os.getenv("POSTGRES_DB", "weatherdb")
DB_USER = os.getenv("POSTGRES_USER", "admin")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "admin")


def get_db_connection():
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
        )
        return conn
    except Exception as e:
        st.error(f"Database connection failed: {e}")
        return None


def fetch_latest_data(limit=50):
    conn = get_db_connection()
    if conn is None:
        return pd.DataFrame()

    try:
        query = f"""
            SELECT window_start, window_end, avg_temp, avg_humidity
            FROM weather_agg
            ORDER BY window_start DESC
            LIMIT {limit}
        """
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Error fetching data: {e}")
        return pd.DataFrame()


def fetch_stats():
    conn = get_db_connection()
    if conn is None:
        return None

    try:
        query = """
            SELECT
                COUNT(*) as total_windows,
                AVG(avg_temp) as overall_avg_temp,
                MAX(avg_temp) as max_temp,
                MIN(avg_temp) as min_temp,
                AVG(avg_humidity) as overall_avg_humidity,
                MAX(avg_humidity) as max_humidity,
                MIN(avg_humidity) as min_humidity
            FROM weather_agg
        """
        cursor = conn.cursor()
        cursor.execute(query)
        stats = cursor.fetchone()
        cursor.close()
        conn.close()
        return stats
    except Exception as e:
        st.error(f"Error fetching stats: {e}")
        return None


st.title("🌤️ Real-Time Weather Stream Dashboard")
st.markdown("Live monitoring of IoT sensor data with 10-second sliding windows")

st.sidebar.header("Settings")
data_limit = st.sidebar.slider("Number of windows to display", 10, 100, 50)

# Auto-refresh every 5 seconds
st_autorefresh(interval=5000, key="data_refresh")
st.sidebar.success("Auto-refreshing every 5 seconds")

# Test database connection first
st.sidebar.markdown("---")
st.sidebar.markdown("**Database Status**")
try:
    test_conn = get_db_connection()
    if test_conn:
        test_conn.close()
        st.sidebar.success("Connected to PostgreSQL")
    else:
        st.sidebar.error("Cannot connect to PostgreSQL")
except Exception as e:
    st.sidebar.error(f"Connection error: {e}")

df = fetch_latest_data(limit=data_limit)

if df.empty:
    st.warning("No data available yet. Waiting for streaming data...")
    st.info("Make sure the Spark streaming job is running and data is being ingested.")
else:
    df = df.sort_values("window_start")

    stats = fetch_stats()

    col1, col2, col3, col4 = st.columns(4)

    with col1:
        st.metric(label="Total Windows", value=f"{stats[0]:,}" if stats else "N/A")

    with col2:
        st.metric(
            label="Avg Temperature (°C)",
            value=f"{stats[1]:.2f}" if stats else "N/A",
            delta=f"Range: {stats[3]:.1f} - {stats[2]:.1f}" if stats else None,
        )

    with col3:
        st.metric(
            label="Avg Humidity (%)",
            value=f"{stats[4]:.2f}" if stats else "N/A",
            delta=f"Range: {stats[6]:.1f} - {stats[5]:.1f}" if stats else None,
        )

    with col4:
        latest_window = df.iloc[-1]["window_start"]
        st.metric(label="Latest Update", value=latest_window.strftime("%H:%M:%S"))

    st.markdown("---")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("📈 Temperature Trend")
        fig_temp = px.line(
            df,
            x="window_start",
            y="avg_temp",
            labels={"window_start": "Time", "avg_temp": "Temperature (°C)"},
            template="plotly_white",
        )
        fig_temp.update_traces(line_color="#FF6B6B", line_width=2)
        fig_temp.update_layout(hovermode="x unified")
        st.plotly_chart(fig_temp, use_container_width=True)

    with col2:
        st.subheader("💧 Humidity Trend")
        fig_humidity = px.line(
            df,
            x="window_start",
            y="avg_humidity",
            labels={"window_start": "Time", "avg_humidity": "Humidity (%)"},
            template="plotly_white",
        )
        fig_humidity.update_traces(line_color="#4ECDC4", line_width=2)
        fig_humidity.update_layout(hovermode="x unified")
        st.plotly_chart(fig_humidity, use_container_width=True)

    st.markdown("---")

    st.subheader("📊 Combined Metrics")
    fig_combined = go.Figure()

    fig_combined.add_trace(
        go.Scatter(
            x=df["window_start"],
            y=df["avg_temp"],
            name="Temperature (°C)",
            mode="lines+markers",
            line=dict(color="#FF6B6B", width=2),
            yaxis="y",
        )
    )

    fig_combined.add_trace(
        go.Scatter(
            x=df["window_start"],
            y=df["avg_humidity"],
            name="Humidity (%)",
            mode="lines+markers",
            line=dict(color="#4ECDC4", width=2),
            yaxis="y2",
        )
    )

    fig_combined.update_layout(
        xaxis=dict(title="Time"),
        yaxis=dict(
            title="Temperature (°C)",
            titlefont=dict(color="#FF6B6B"),
            tickfont=dict(color="#FF6B6B"),
        ),
        yaxis2=dict(
            title="Humidity (%)",
            titlefont=dict(color="#4ECDC4"),
            tickfont=dict(color="#4ECDC4"),
            overlaying="y",
            side="right",
        ),
        hovermode="x unified",
        template="plotly_white",
    )

    st.plotly_chart(fig_combined, use_container_width=True)

    st.markdown("---")

    st.subheader("📋 Recent Data Table")
    display_df = df.copy()
    display_df["window_start"] = display_df["window_start"].dt.strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    display_df["window_end"] = display_df["window_end"].dt.strftime("%Y-%m-%d %H:%M:%S")
    display_df = display_df.sort_values("window_start", ascending=False)
    display_df.columns = [
        "Window Start",
        "Window End",
        "Avg Temp (°C)",
        "Avg Humidity (%)",
    ]
    st.dataframe(display_df, use_container_width=True)

st.sidebar.markdown("---")
st.sidebar.info(
    """
    **Data Pipeline:**
    - Producer → Kafka (3 brokers)
    - Spark Cluster (1 master + 2 workers)
    - PostgreSQL Storage
    - Streamlit Dashboard

    **Window:** 10s sliding, 5s slide
    """
)
