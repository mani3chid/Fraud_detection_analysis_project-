import json
import time
import random
from faker import Faker
from kafka import KafkaProducer

from kafka.errors import NoBrokersAvailable

fake = Faker('en_IN')

# Set up the Kafka Producer with retries
producer = None
while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9092'],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    except NoBrokersAvailable:
        print("⏳ Waiting for Kafka to be ready...")
        time.sleep(5)

def generate_order():
    products = [
        {"name": "Wireless Mouse", "vendor": "Logitech", "base_price": 999.0},
        {"name": "Mechanical Keyboard", "vendor": "Razer", "base_price": 4500.0},
        {"name": "Gaming Monitor", "vendor": "Asus", "base_price": 15000.0},
        {"name": "Noise-Cancelling Headphones", "vendor": "Sony", "base_price": 8500.0},
        {"name": "Laptop Stand", "vendor": "Amazon Basics", "base_price": 800.0}
    ]
    
    product = random.choice(products)
    
    # Introduce two types of anomalies: Bulk Orders and Bad Data (Negative Price)
    is_bulk_anomaly = random.random() < 0.05 
    is_bad_data = random.random() < 0.05 
    
    quantity = random.randint(50, 100) if is_bulk_anomaly else random.randint(1, 4)
    total_price = product["base_price"] * quantity
    
    # Inject negative price logic
    if is_bad_data:
        total_price = -abs(total_price) # Force negative price
    
    order = {
        "order_id": fake.uuid4(),
        "customer_name": fake.name(),
        "product_name": product["name"],
        "vendor": product["vendor"],
        "quantity": quantity,
        "price_inr": round(total_price, 2),
        "timestamp": time.strftime('%Y-%m-%d %H:%M:%S'),
        "is_synthetic_anomaly": is_bulk_anomaly or is_bad_data 
    }
    return order

if __name__ == "__main__":
    print("Sending live orders to Kafka... (Press Ctrl+C to stop)")
    print("Watch out for massive bulk orders and negative price data! 🚨")
    
    try:
        while True:
            new_order = generate_order()
            producer.send('live_orders', new_order)
            
            alert = "🚨 ANOMALY 🚨" if new_order["is_synthetic_anomaly"] else ""
            print(f"Sent: {new_order['quantity']}x {new_order['product_name']} for ₹{new_order['price_inr']} {alert}")
            
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nOrder stream stopped.")
        producer.close()