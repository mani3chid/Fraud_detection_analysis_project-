from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum as _sum, count as _count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType
import redis
import json

# 1. Initialize Spark Session with Kafka Connector
spark = SparkSession.builder \
    .appName("RealTimeRetailAnalytics") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

# Reduce logging noise
spark.sparkContext.setLogLevel("WARN")

# 2. Define the Schema to match the Order Generator
schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("vendor", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price_inr", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("is_synthetic_anomaly", BooleanType(), True) 
])

# 3. Read the Live Stream from Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "live_orders") \
    .option("startingOffsets", "latest") \
    .load()

# 4. Parse the Binary Kafka values into JSON
parsed_df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# 5. The Redis Sink Function (The "Brain")
def write_to_redis(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Persist the dataframe as we are going to use it across multiple actions
    batch_df.persist()

    # Register the batch as a temporary SQL table so we can use pure Spark SQL queries!
    spark = batch_df.sparkSession
    batch_df.createOrReplaceTempView("batch_data")

    # Initialize Redis Connection inside the batch
    r = redis.Redis(host='localhost', port=6379, db=0, decode_responses=True)

    # --- BRANCH A: ANOMALY & FRAUD DETECTION ---
    # We flag negative prices or massive bulk quantities (>10) using Spark SQL
    anomalies_df = spark.sql("""
        SELECT * FROM batch_data 
        WHERE price_inr < 0 OR quantity > 10
    """)
    anomalies_rows = anomalies_df.collect()
    
    for row in anomalies_rows:
        # Convert row to dict and then json to simulate Pandas row.to_json()
        row_dict = row.asDict()
        # Push the raw JSON to a Redis List for the Dashboard "Alerts" section
        r.lpush('fraud_alerts', json.dumps(row_dict))
    
    if anomalies_rows:
        # Keep only the latest 50 alerts to prevent memory bloat
        r.ltrim('fraud_alerts', 0, 49) 

    # --- BRANCH B: CLEAN BUSINESS METRICS ---
    # Only process data that is NOT an anomaly
    clean_data_df = spark.sql("""
        SELECT * FROM batch_data 
        WHERE price_inr >= 0 AND quantity <= 10
    """)
    clean_data_df.createOrReplaceTempView("clean_data")
    
    # Calculate total revenue and total orders using Spark SQL
    agg_df = spark.sql("""
        SELECT 
            SUM(price_inr) as total_revenue, 
            COUNT(*) as total_orders 
        FROM clean_data
    """).collect()
    
    if agg_df and len(agg_df) > 0 and agg_df[0]['total_orders'] > 0:
        row = agg_df[0]
        total_revenue = float(row['total_revenue'])
        total_orders = int(row['total_orders'])
        
        # Update Global KPIs in Redis
        r.incrbyfloat('global_revenue', total_revenue)
        r.incrby('global_orders', total_orders)

        # Update Top Selling Products (Stored in a Redis Hash) using explicit Spark SQL
        sales_agg_df = spark.sql("""
            SELECT product_name, SUM(quantity) as qty 
            FROM clean_data 
            GROUP BY product_name
        """).collect()
        
        for sales_row in sales_agg_df:
            product = sales_row['product_name']
            qty = int(sales_row['qty'])
            r.hincrby('top_products', product, qty)

    # Release cached dataframe
    batch_df.unpersist()

# 6. Start the Streaming Query
print("🚀 Spark Engine is starting...")
print("Ingesting from Kafka -> Filtering Anomalies -> Sinking to Redis...")

query = parsed_df.writeStream \
    .outputMode("append") \
    .foreachBatch(write_to_redis) \
    .start()

query.awaitTermination()