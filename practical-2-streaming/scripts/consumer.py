import json
from kafka import KafkaConsumer
from minio import Minio
from datetime import datetime
import io

# Подключение к MinIO
minio_client = Minio(
    "localhost:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

BUCKET = "warehouse"

consumer = KafkaConsumer(
    "raw_telemetry",
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='streaming-lab-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    consumer_timeout_ms=10000  # остановится через 10 сек без новых сообщений
)

print(f"📥 Listening on 'raw_telemetry'. Writing to MinIO bucket '{BUCKET}'...")

batch = []
batch_size = 5

for msg in consumer:
    event = msg.value
    batch.append(event)
    print(f"✅ Consumed: {event}")

    if len(batch) >= batch_size:
        # Сохраняем батч в MinIO как JSON
        today = datetime.utcnow().strftime("%Y-%m-%d")
        ts = datetime.utcnow().strftime("%H%M%S")
        object_name = f"telemetry/{today}/batch_{ts}.json"
        data = json.dumps(batch, indent=2).encode('utf-8')
        minio_client.put_object(BUCKET, object_name, io.BytesIO(data), len(data))
        print(f"💾 Saved {len(batch)} events to {object_name}")
        batch = []

print("🏁 Consumer finished (timeout)")
consumer.close()