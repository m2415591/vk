import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Создаём топик (если нет)
from kafka.admin import KafkaAdminClient, NewTopic
admin = KafkaAdminClient(bootstrap_servers='localhost:9092')
try:
    admin.create_topics([NewTopic(name="raw_telemetry", num_partitions=1, replication_factor=1)])
    print("✅ Topic 'raw_telemetry' created")
except Exception as e:
    print(f"Topic already exists or error: {e}")

devices = ["sensor_1", "sensor_2", "sensor_3", "sensor_4"]

print("🚀 Starting producer. Press Ctrl+C to stop.")
try:
    for i in range(50):  # 50 событий для демо
        event = {
            "device_id": random.choice(devices),
            "timestamp": datetime.utcnow().isoformat(),
            "temperature": round(random.uniform(15.0, 35.0), 2),
            "pressure": round(random.uniform(980.0, 1030.0), 2),
            "event_id": i
        }
        producer.send("raw_telemetry", value=event)
        print(f"📤 Sent: {event}")
        time.sleep(0.5)  # пауза, чтобы было видно в логах
except KeyboardInterrupt:
    print("Stopped by user")
finally:
    producer.flush()
    producer.close()