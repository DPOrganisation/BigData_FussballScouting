import json, time, random, uuid, os
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "bundesliga.live.events")
EVENTS = ["pass", "shot", "tackle", "foul", "interception", "goal"]

# Verbindung mit Retry (Kafka braucht beim Start manchmal ein paar Sekunden)
producer = None
for attempt in range(30):
    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        break
    except NoBrokersAvailable:
        print(f"Kafka noch nicht da, retry {attempt+1}/30 ...")
        time.sleep(2)
if producer is None:
    raise SystemExit("Kafka nicht erreichbar unter " + BOOTSTRAP)

print(f"Sende Events an {BOOTSTRAP} / Topic {TOPIC} ... (Strg+C zum Stoppen)")
while True:
    evt = {
        "event_id": str(uuid.uuid4()),
        "match_id": random.randint(213, 228),
        "player_id": random.randint(4000, 4200),
        "type": random.choice(EVENTS),
        "minute": random.randint(1, 90),
        "ts": datetime.now(timezone.utc).isoformat(),
    }
    producer.send(TOPIC, evt)
    producer.flush()
    print("sent", evt)
    time.sleep(0.5)
