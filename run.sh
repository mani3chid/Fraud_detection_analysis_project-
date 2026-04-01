#!/bin/bash
echo "🚀 Starting Kafka, Zookeeper, and Redis via Docker Compose..."
docker compose up -d

echo "⏳ Waiting for services to initialize (20s)..."
sleep 20

echo "📦 Starting order generator in background..."
python3 order_generator.py &
ORDER_PID=$!

echo "🧠 Starting Spark pipeline in background..."
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
python3 spark_redis_pipeline.py &
SPARK_PID=$!

echo "📊 Starting Streamlit dashboard..."
echo "Press Ctrl+C to stop the entire project."

# Cleanup function to kill background processes if script is stopped
cleanup() {
    echo "🛑 Stopping services..."
    kill $ORDER_PID 2>/dev/null
    kill $SPARK_PID 2>/dev/null
    docker compose stop
    echo "✅ All services stopped."
    exit 0
}

trap cleanup SIGINT SIGTERM EXIT

python3 -m streamlit run dashboard.py
