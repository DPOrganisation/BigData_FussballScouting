# Setup-Anleitung — Bundesliga Scouting Plattform

## Voraussetzungen

- Python 3.11+
- Docker & Docker Compose
- Git

---

## 1. Repository klonen & Python-Umgebung

```bash
git clone https://github.com/Pavex53/BigData_FussballScouting.git
cd BigData_FussballScouting

# Virtuelle Umgebung erstellen
python -m venv .venv
source .venv/bin/activate        # Mac/Linux
.venv\Scripts\activate           # Windows

pip install -r requirements.txt
```

---

## 2. Umgebungsvariablen (.env)

```bash
cp .env.example .env
```

Dann `.env` öffnen und euren **Bzzoiro API Token** eintragen:

```
BZZOIRO_API_TOKEN=DEIN_TOKEN_HIER
```

Token bekommt ihr unter: https://sports.bzzoiro.com/

---

## 3. Alle Services starten (Docker)

```bash
docker-compose up -d
```

Das startet:

| Service      | URL                            | Login         |
|---|---|---|
| MinIO        | http://localhost:9001           | minioadmin / minioadmin |
| Kafka UI     | http://localhost:8080           | — |
| PostgreSQL   | localhost:5432                  | scouting / scouting |
| Superset     | http://localhost:8088           | admin / admin |
| Grafana      | http://localhost:3000           | admin / admin |

---

## 4. MinIO Bucket anlegen

1. Öffne http://localhost:9001
2. Login: minioadmin / minioadmin
3. Klicke **Create Bucket**
4. Name: `scouting-raw`
5. Noch ein Bucket: `scouting-curated`

---

## 5. Batch Ingestion — Rohdaten von API holen

```bash
python ingestion/fetch_bundesliga.py
```

Die Rohdaten landen unter `data/raw/bundesliga/`

Struktur:
```
data/raw/bundesliga/
  meta/          <- Liga, Saisons, Standings, Manifest
  teams/         <- Team-Liste und Detail-Infos
  players/       <- Alle Spieler pro Team
  seasons/
    {id}/        <- Events, Event-Details (Shotmap, xG, Lineups), Player-Stats
  live/          <- Live-Match-Daten
  predictions/   <- Match-Vorhersagen
```

---

## 6. Spark Transformation — Raw zu Curated

```bash
python processing/spark_transform.py
```

Das schreibt kuratierte Parquet-Tabellen nach:
```
data/curated/
  players/
  teams/
  standings/
  matches/{season_id}/
  player_match_stats/{season_id}/
```

Diese Tabellen sind die Grundlage für:
- Scouting Score
- Similarity Score
- Form Index
- Talent Radar

---

## 7. Kafka Streaming — Live Events

Erst sicherstellen dass Kafka läuft:
```bash
docker-compose up -d kafka
```

Dann Producer starten:
```bash
python ingestion/kafka_live_producer.py
```

Live-Events werden alle 60 Sekunden in das Topic `bundesliga.live.events` geschrieben.
Kafka UI zur Kontrolle: http://localhost:8080

---

## 8. Superset — Analytics Dashboard

1. Öffne http://localhost:8088 (admin / admin)
2. Settings → Database Connections → + Database
3. Wähle PostgreSQL
4. Connection String: `postgresql://scouting:scouting@postgres:5432/scouting`
5. Danach können Datasets aus euren kuratierten Tabellen hinzugefügt werden

---

## 9. Grafana — Pipeline Monitoring

1. Öffne http://localhost:3000 (admin / admin)
2. Configuration → Data Sources → Add PostgreSQL
3. Host: `postgres:5432`, DB: `scouting`, User: `scouting`, PW: `scouting`
4. Dashboards für Datenfreshness, Pipeline-Status und Kafka-Monitoring anlegen

---

## Typischer Workflow

```
1. docker-compose up -d
2. python ingestion/fetch_bundesliga.py   <- Rohdaten holen
3. python processing/spark_transform.py  <- Kuratierte Tabellen bauen
4. Superset / Grafana öffnen             <- Dashboards ansehen
5. python ingestion/kafka_live_producer.py (optional, nur bei Spieltag)
```

---

## Tipps

- `.env` niemals in Git committen! Nur `.env.example` ist im Repository.
- `data/` ist in `.gitignore` eingetragen — Rohdaten landen nicht im Repo.
- Zum Reset aller Docker-Daten: `docker-compose down -v`
