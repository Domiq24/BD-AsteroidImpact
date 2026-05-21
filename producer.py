import json
import random
import threading
from time import sleep
from datetime import datetime
from kafka import KafkaProducer

KAFKA_TOPIC="impact_prediction"
SERVER="localhost:9092"
LAG=3

def run_kafka_producer(stop_producer: threading.Event):
    print("Kafka producer starting...")
    producer = KafkaProducer(
        bootstrap_servers=[SERVER],
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        api_version=(4, 1, 2)
    )

    while not stop_producer.is_set():
        message = {
            "time": str(datetime.now()),
            "energy": random.uniform(4.23e-5, 1.2e5),
            "moid": random.uniform(1.25e-6, 0.26),
            "orbit_id": random.randint(1, 50),
            "e": random.uniform(0.012, 0.96),
            "n_imp": random.randint(1, 700),
            "h": random.uniform(17.6, 32.5),
            "condition_code": random.randint(0, 9),
            "ad": random.uniform(0.98, 6.9)
        }

        producer.send(KAFKA_TOPIC, value=message)
        print(message)
        sleep(LAG)
    print("Kafka producer closing...")
    producer.close()
    print("Kafka closed")

if __name__ == "__main__":
    prod_event = threading.Event()
    prod_thread = threading.Thread(target=run_kafka_producer, args=(prod_event,))
    try:
        prod_thread.start()
    except KeyboardInterrupt:
        prod_event.set()
        prod_thread.join()