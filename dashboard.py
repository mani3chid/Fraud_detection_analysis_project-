import streamlit as st
import redis
import pandas as pd
import json
import time

# --- Configuration ---
st.set_page_config(page_title="Real-Time Retail Analytics", layout="wide", page_icon="🛒")

# Connect to Redis (Cached so it doesn't reconnect on every loop)
@st.cache_resource
def get_redis_client():
    return redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)

r = get_redis_client()

st.title("🌐 Live E-Commerce & Fraud Analytics")
st.markdown("Powered by Apache Kafka, PySpark Structured Streaming, and Redis")

# Create a single placeholder to overwrite in the loop
placeholder = st.empty()

while True:
    with placeholder.container():
        try:
            # 1. Fetch Global Metrics from Redis
            total_orders = r.get('global_orders') or 0
            total_revenue = r.get('global_revenue') or 0.0

            # Display Top KPIs
            c1, c2 = st.columns(2)
            c1.metric("Total Clean Orders", int(total_orders))
            c2.metric("Total Revenue (₹)", f"₹ {float(total_revenue):,.2f}")

            st.markdown("---")

            col1, col2 = st.columns(2)

            # 2. Top Selling Products (Read from Redis Hash)
            with col1:
                st.subheader("🔥 Top Selling Products")
                top_products = r.hgetall('top_products')
                
                if top_products:
                    # Convert Redis hash to Pandas DataFrame for Streamlit charts
                    df_products = pd.DataFrame(list(top_products.items()), columns=['Product', 'Quantity'])
                    df_products['Quantity'] = df_products['Quantity'].astype(int)
                    df_products = df_products.sort_values(by='Quantity', ascending=False)
                    
                    st.bar_chart(df_products.set_index('Product'))
                else:
                    st.info("Waiting for product data from Spark...")

            # 3. Anomaly / Fraud Alerts (Read from Redis List)
            with col2:
                st.subheader("🚨 Live Fraud/Anomaly Alerts")
                # Get the latest 10 alerts pushed by Spark
                alerts = r.lrange('fraud_alerts', 0, 10) 
                
                if alerts:
                    # Parse the JSON strings back into dictionaries
                    alert_data = [json.loads(a) for a in alerts]
                    df_alerts = pd.DataFrame(alert_data)
                    
                    # Display the suspicious data
                    st.error(f"{len(alerts)} recent anomalies detected!")
                    st.dataframe(
                        df_alerts[['order_id', 'product_name', 'quantity', 'price_inr']], 
                        width="stretch",
                        hide_index=True
                    )
                else:
                    st.success("System monitoring. No anomalies detected yet.")

        except redis.ConnectionError:
            st.error("⚠️ Cannot connect to Redis. Is the Docker container running?")
            
    # Refresh the dashboard every 2 seconds
    time.sleep(2)