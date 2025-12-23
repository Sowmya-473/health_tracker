import time
import json
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BROKER = "localhost:29092"   # 👈 VERY IMPORTANT
KAFKA_TOPIC = "vitals_pred"
CSV_PATH = "data.csv"   # adjust if needed

# ---- Connect with retries ----
producer = None
for attempt in range(1, 11):
    try:
        print(f"🔌 Connecting to Kafka ({KAFKA_BROKER}) attempt {attempt}/10 ...")
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        print("✅ Connected to Kafka!")
        break
    except NoBrokersAvailable as e:
        print(f"⚠️ Attempt {attempt}/10 failed: {e}")
        time.sleep(3)

if producer is None:
    raise RuntimeError("❌ Could not connect to Kafka after 10 attempts")

# ---- Load dataset ----
df = pd.read_csv(CSV_PATH)
print(f"✅ Loaded dataset: {df.shape[0]} rows, {df.shape[1]} columns")

# ---- Stream rows ----
print(f"📡 Streaming to Kafka topic '{KAFKA_TOPIC}'...")
for i, row in df.iterrows():
    msg = row.to_dict()
    producer.send(KAFKA_TOPIC, value=msg)
    if (i + 1) % 10 == 0:
        print(f"📤 Sent {i+1}/{len(df)} rows")
    time.sleep(0.2)  # slow down a bit so you can see updates

producer.flush()
print("🏁 Done streaming!")
