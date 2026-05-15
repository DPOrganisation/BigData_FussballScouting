#!/usr/bin/env python3
"""
Kafka Live Producer — Streaming Ingestion
Pollt alle 60 Sekunden Live-Match-Daten von der Bzzoiro API
und sendet Events an Kafka-Topics.

Voraussetzungen:
    pip install requests python-dotenv kafka-python

Start (nachdem Kafka via docker-compose laeuft):
    python ingestion/kafka_live_producer.py
"""

import os
import json
import time
import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
from urllib.parse import urljoin

load_dotenv()

BASE_URL = "https://sports.bzzoiro.com/api/"
LEAGUE_ID = int(os.getenv("LEAGUE_ID", 5))
TZ = os.getenv("TIMEZONE", "Europe/Berlin")
API_TOKEN = os.getenv("BZZOIRO_API_TOKEN", "")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_LIVE = os.getenv("KAFKA_TOPIC_LIVE_EVENTS", "bundesliga.live.events")
POLL_INTERVAL = 60

if not API_TOKEN:
    raise SystemExit("FEHLER: BZZOIRO_API_TOKEN nicht gesetzt.")

HEADERS = {
    "Authorization": f"Token {API_TOKEN}",
    "Accept": "application/json",
    "User-Agent": "bundesliga-scouting-kafka/1.0",
}


def get_live_events() -> list:
    url = urljoin(BASE_URL, "live/")
    r = requests.get(url, headers=HEADERS, params={"tz": TZ, "full": "true"}, timeout=30)
    r.raise_for_status()
    data = r.json()
    if isinstance(data, dict) and "results" in data:
        return data["results"]
    return data if isinstance(data, list) else []


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )
    print(f"Kafka Producer gestartet. Topic: {TOPIC_LIVE} | Poll: {POLL_INTERVAL}s")

    while True:
        try:
            events = get_live_events()
            for event in events:
                key = event.get("id", "unknown")
                producer.send(TOPIC_LIVE, key=key, value=event)
            producer.flush()
            print(f"[{time.strftime('%H:%M:%S')}] {len(events)} Live-Events gesendet")
        except Exception as e:
            print(f"[FEHLER] {e}")
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
