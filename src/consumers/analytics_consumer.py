import json
from confluent_kafka import Consumer, KafkaError

def run_analytics_consumer():
    conf = {
        'bootstrap.servers': 'localhost:9094',
        'group.id': 'retail-analytics-v1',
        'auto.offset.reset': 'earliest', # Start from the beginning if no offset exists
        'enable.auto.commit': True       # Automatically tell Kafka we've read the message
    }

    consumer = Consumer(conf)
    consumer.subscribe(['retail_transactions'])

    # Internal State
    total_sales_usd = 0.0
    transaction_count = 0
    top_location = {"name": None, "count": 0}
    locations = {}

    print("Analytics Consumer is live... Listening for events.")

    try:
        while True:
            msg = consumer.poll(1.0) # Timeout of 1 second

            if msg is None: continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF: continue
                else: print(msg.error()); break

            # 1. Deserialize
            data = json.loads(msg.value().decode('utf-8'))
            
            # 2. Update State
            amount = data.get('amount', 0)
            loc = data.get('location', 'Unknown')
            
            total_sales_usd += amount
            transaction_count += 1
            
            # Track most popular location
            locations[loc] = locations.get(loc, 0) + 1
            if locations[loc] > top_location["count"]:
                top_location = {"name": loc, "count": locations[loc]}

            # 3. Terminal Dashboard
            print(f"\rTotal Sales: ${total_sales_usd:,.2f} | Txns: {transaction_count} | Hot Spot: {top_location['name']}", end="")

    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    run_analytics_consumer()