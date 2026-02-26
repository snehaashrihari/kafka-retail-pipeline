import json
import random
import time
from datetime import datetime
from confluent_kafka import Producer

# Configuration for a local or cloud Kafka instance
conf = {
    'bootstrap.servers': 'localhost:9094',
    'client.id': 'retail-producer-v1',
    'acks': 'all',
    'retries': 5,
    'socket.timeout.ms': 60000,
    'metadata.request.timeout.ms': 60000
}

producer = Producer(conf)

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result. """
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

def generate_transaction():
    """ Creates a realistic e-commerce event. """
    user_id = f"user_{random.randint(100, 999)}"
    return {
        "event_time": datetime.utcnow().isoformat(),
        "user_id": user_id,
        "product_id": random.choice(["phone_12", "laptop_01", "headphones_v2", "charger_qc"]),
        "amount": round(random.uniform(10.0, 1200.0), 2),
        "status": random.choice(["purchase", "add_to_cart", "click"]),
        "location": random.choice(["New York", "London", "Tokyo", "Berlin"])
    }

# Main Loop: Simulating a live stream of data
try:
    print("Starting Producer... Press Ctrl+C to stop.")
    while True:
        transaction = generate_transaction()
        
        # Trigger an asynchronous produce
        producer.produce(
            topic='retail_transactions', 
            key=transaction['user_id'], # Keying by user_id ensures order for that user
            value=json.dumps(transaction).encode('utf-8'),
            callback=delivery_report
        )
        
        # Serve delivery reports from previous produce calls
        producer.poll(0)
        
        time.sleep(0.5) # Simulate a transaction every 500ms

except KeyboardInterrupt:
    print("\nStopping producer...")
finally:
    # Flush ensures all messages in the buffer are sent before closing
    producer.flush()