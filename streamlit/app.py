import streamlit as st
import pandas as pd
import psycopg2
import os

# Page configuration
st.set_page_config(page_title="Batch ETL Dashboard", page_icon="📈", layout="wide")

# Custom CSS for aesthetics
st.markdown("""
<style>
    .main {
        background-color: #0e1117;
    }
    h1 {
        color: #00ffcc;
        text-align: center;
        font-family: 'Inter', sans-serif;
    }
    .metric-card {
        background-color: #1e2530;
        padding: 20px;
        border-radius: 10px;
        box-shadow: 0 4px 6px rgba(0,0,0,0.3);
        text-align: center;
        margin: 10px;
        border-left: 5px solid #00ffcc;
    }
    .metric-value {
        font-size: 2em;
        font-weight: bold;
        color: #ffffff;
    }
    .metric-label {
        font-size: 1.1em;
        color: #a0aab5;
    }
</style>
""", unsafe_allow_html=True)

st.title("🚀 Data Lakehouse Operations")
st.markdown("---")

@st.cache_data(ttl=600)
def load_data():
    try:
        conn = psycopg2.connect(
            host=os.environ.get('DB_HOST', 'postgres'),
            database=os.environ.get('DB_NAME', 'airflow'),
            user=os.environ.get('DB_USER', 'airflow'),
            password=os.environ.get('DB_PASSWORD', 'airflow')
        )
        query = "SELECT event_date, event_type, total_events, total_revenue, average_order_value FROM daily_business_metrics;"
        df = pd.read_sql(query, conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Error connecting to database: {e}")
        return pd.DataFrame()

df = load_data()

if df.empty:
    st.warning("No data available in the Gold layer yet. Please run the Airflow pipeline.")
else:
    # Ensure correct data types
    df['event_date'] = pd.to_datetime(df['event_date'])
    
    # 1. Top Level KPIs
    total_revenue = df['total_revenue'].sum()
    total_events = df['total_events'].sum()
    avg_order = df[df['event_type'] == 'purchase']['average_order_value'].mean()
    
    col1, col2, col3 = st.columns(3)
    with col1:
        st.markdown(f'<div class="metric-card"><div class="metric-label">Total Revenue</div><div class="metric-value">${total_revenue:,.2f}</div></div>', unsafe_allow_html=True)
    with col2:
        st.markdown(f'<div class="metric-card"><div class="metric-label">Total Events</div><div class="metric-value">{total_events:,}</div></div>', unsafe_allow_html=True)
    with col3:
        avg_order_display = f"${avg_order:,.2f}" if not pd.isna(avg_order) else "$0.00"
        st.markdown(f'<div class="metric-card"><div class="metric-label">Avg Purchase Value</div><div class="metric-value">{avg_order_display}</div></div>', unsafe_allow_html=True)
        
    st.markdown("<br>", unsafe_allow_html=True)
    
    # 2. Time-series chart for Events Trend
    st.subheader("📈 Daily Event Volume Trend")
    daily_events = df.groupby('event_date')['total_events'].sum().reset_index()
    st.line_chart(daily_events.set_index('event_date'), use_container_width=True, height=300)
    
    # 3. Bar chart for Event Type Distribution
    st.subheader("📊 Event Type Distribution")
    event_distribution = df.groupby('event_type')['total_events'].sum().reset_index()
    event_distribution = event_distribution.set_index('event_type')
    st.bar_chart(event_distribution, use_container_width=True, height=300)

    # Raw Data Expander
    with st.expander("View Raw Aggregated Data (Gold Layer)"):
        st.dataframe(df.sort_values(by=['event_date', 'event_type'], ascending=[False, True]), use_container_width=True)
