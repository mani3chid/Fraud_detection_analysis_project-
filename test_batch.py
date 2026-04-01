from pyspark.sql import SparkSession
from pyspark.sql.types import *
import json

spark = SparkSession.builder.master("local[*]").getOrCreate()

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

data = [
    ("1", "A", "Mouse", "L", 2, 100.0, "2021", False),
    ("2", "B", "Key", "R", 15, 200.0, "2021", True)
]

batch_df = spark.createDataFrame(data, schema)

# The logic I inserted:
from pyspark.sql.functions import col, sum as _sum, count as _count

if batch_df.isEmpty():
    print("empty")
else:
    batch_df.persist()
    print("persisted")

anomalies_df = batch_df.filter((col('price_inr') < 0) | (col('quantity') > 10))
anomalies_rows = anomalies_df.collect()

for row in anomalies_rows:
    row_dict = row.asDict()
    print(json.dumps(row_dict))

clean_data_df = batch_df.filter((col('price_inr') >= 0) & (col('quantity') <= 10))
agg_df = clean_data_df.agg(
    _sum('price_inr').alias('total_revenue'),
    _count('*').alias('total_orders')
).collect()

if agg_df and len(agg_df) > 0 and agg_df[0]['total_orders'] > 0:
    row = agg_df[0]
    total_revenue = float(row['total_revenue'])
    total_orders = int(row['total_orders'])
    print("Rev", total_revenue, "Ord", total_orders)
    
    sales_agg_df = clean_data_df.groupBy('product_name').agg(_sum('quantity').alias('qty')).collect()
    for sales_row in sales_agg_df:
        product = sales_row['product_name']
        qty = int(sales_row['qty'])
        print("prod", product, "qty", qty)

batch_df.unpersist()
print("Success")
