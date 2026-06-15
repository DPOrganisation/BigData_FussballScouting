# Bundesliga Scouting Plattform — Big Data

Datengetriebene Scouting-Plattform für die Deutsche Bundesliga.  
Daten kommen von der [Bzzoiro Sports Data API](https://sports.bzzoiro.com/leagues/5/).

---

## Architektur

```
Fussball-API ──► Raw JSON ──► Spark Batch ──► Curated Parquet / MinIO
                                                        │
Event-Generator ──► Kafka ──► Spark Streaming ──────────┤
                                                        ▼
                                                  PostgreSQL
                                                 /    |    \
                                          Superset  Grafana  KI-Agent
```

---

## Tech Stack

| Komponente       | Technologie                        |
|------------------|------------------------------------|
| Datenquelle      | Bzzoiro Sports Data API (Bundesliga)|
| Batch Ingestion  | Python + Apache Spark              |
| Streaming        | Apache Kafka + Spark Structured Streaming |
| Object Store     | MinIO (Lakehouse)                  |
| Serving DB       | PostgreSQL                         |
| Analytics        | Apache Superset                    |
| Monitoring       | Grafana                            |
| KI-Agent         | Python (regelbasierter Text-to-SQL)|

---

## Quick Start

### 1. Repo klonen & Umgebung vorbereiten

```bash
git clone https://github.com/DPOrganisation/BigData_FussballScouting.git
cd BigData_FussballScouting
cp .env.example .env        # API-Token eintragen
pip install -r requirements.txt
```

### 2. Alle Services starten

```bash
docker compose up -d
```

Gestartete Services: PostgreSQL, Kafka, Zookeeper, MinIO, Superset, Grafana, Kafka-UI.

### 3. Batch-Daten laden

```bash
python ingestion/fetch_bundesliga.py
python processing/spark_transform.py
```

### 4. Streaming starten (Kafka → PostgreSQL)

Spark-Container manuell starten (einmalig):

```bash
docker run -d --name spark-master \
  --network bigdata_fussballscouting_default \
  --add-host=host.docker.internal:host-gateway \
  --user 0 \
  -v ~/BigData_FussballScouting:/workspace \
  -w /workspace \
  apache/spark-py:latest \
  tail -f /dev/null

docker exec -it spark-master pip install kafka-python psycopg2-binary python-dotenv
```

Event-Generator starten (simuliert Live-Spielereignisse → Kafka):

```bash
docker exec -d spark-master python3 /workspace/processing/event_generator.py
```

Spark Structured Streaming starten (Kafka → PostgreSQL `live_events`):

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.7.3 \
  /workspace/processing/spark_streaming.py
```

---

## KI-Agent (Text-to-SQL)

Der Agent übersetzt natürlichsprachige Befehle direkt in SQL-Abfragen auf PostgreSQL — ohne externes LLM, vollständig lokal, read-only.

### Agent starten

```bash
python agent/scout_agent.py
```

### Verfügbare Befehle

| Befehl | Was er macht |
|---|---|
| `Befehle` / `Hilfe` | Zeigt diese Übersicht |
| `Top 10 nach Score` | Beste Scouting Scores |
| `Top 10 nach Toren` | Meiste Tore (+ Assists) |
| `Top 10 nach Minuten` | Meiste Spielminuten |
| `Steigende Form / Aufsteiger` | Spieler mit steigendem Form-Trend (Talent-Scan) |
| `Vergleiche <A> und <B>` | Zwei Spieler gegenüberstellen |
| `Finde Spieler unter <Alter>` | Alle Spieler jünger als N Jahre |
| `Alle Spieler aus <Team>` | Kader eines Vereins |
| `Ähnliche Spieler zu <Name>` | Spielstil-Similarity |
| `U23-Spieler nach Toren` | Beste Talente (≤23) nach Toren |
| *(leere Eingabe)* | Beendet den Agenten |

**Beispiele:**

```
> Vergleiche Musiala und Wirtz
> Finde Spieler unter 21
> Alle Spieler aus Wolfsburg
> Ähnliche Spieler zu Gnabry
```

---

## Projektstruktur

```
ingestion/            Daten von API holen (Batch + Kafka Streaming)
processing/           Spark-Jobs (Transform, KPIs, Features, Streaming)
agent/                KI-Agent (Text-to-SQL, scout_agent.py)
analytics/            Superset / Grafana Konfigurationen
api/                  Hilfsskripte / API-Wrapper
data/                 Rohdaten + kuratierte Tabellen (lokal, in .gitignore)
docs/                 Setup-Anleitungen
docker-compose.yml    Alle Services lokal starten
requirements.txt      Python-Abhängigkeiten
.env.example          Umgebungsvariablen-Template
```

---

## Service URLs (nach `docker compose up -d`)

| Service      | URL                        | Zugangsdaten         |
|--------------|----------------------------|----------------------|
| Grafana      | http://localhost:3000       | admin / admin        |
| Superset     | http://localhost:8088       | admin / admin        |
| MinIO        | http://localhost:9001       | minioadmin / minioadmin |
| Kafka UI     | http://localhost:8080       | –                    |
| PostgreSQL   | localhost:5432              | scouting / scouting  |

---

## Datenschutz / DSGVO

Es werden ausschließlich öffentlich verfügbare bzw. synthetische Spielleistungsdaten verwendet. Keine personenbezogenen Echtdaten im Sinne der DSGVO werden verarbeitet. Der KI-Agent operiert read-only und hat keinen Schreibzugriff auf die Datenbank.

---

## Team

Leonardo Berisha, Dennis Berisha, Enes Albayrak, Arilla Kahraman, Aras Sheikho  
RedGold Football — FC Bayern / LAFC Joint Venture Data Scouting
