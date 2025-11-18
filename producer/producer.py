import json, time, random, os
from kafka import KafkaProducer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather_stream")

def make_record():
    return {
        "sensor_id": random.randint(100, 105),
        "temp": round(random.uniform(20, 35), 1),
        "humidity": random.randint(40, 80),
        "wind_speed": round(random.uniform(2, 10), 1),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S")
    }

def main():
    brokers = [b.strip() for b in KAFKA_BROKER.split(',')]
    producer = KafkaProducer(
        bootstrap_servers=brokers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=50,
        retries=5,
    )
    print(f"[producer] sending to {KAFKA_BROKER} topic={KAFKA_TOPIC}")
    while True:
        rec = make_record()
        producer.send(KAFKA_TOPIC, rec)
        producer.flush()
        print(f"[producer] sent: {rec}")
        time.sleep(2)

if __name__ == "__main__":
    main()
