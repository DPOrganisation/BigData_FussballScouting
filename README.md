# Bundesliga Scouting Plattform — Big Data

Datengetriebene Scouting-Plattform für die Deutsche Bundesliga.
Die Daten stammen von der [Bzzoiro Sports Data API](https://sports.bzzoiro.com/leagues/5/).

Von Rohdaten bis Dashboard mit **einem Befehl**: `python run_pipeline.py`.

---

## Architektur

```
Bzzoiro API ──► Raw JSON (data/raw) ──► Spark Batch ──► Curated Parquet (data/curated)
                                                              │
                                                              ├──► MinIO  (Lakehouse: scouting-raw / scouting-curated)
                                                              ▼
                                                         PostgreSQL  ──►  Scores · Form · Similarity
                                                              │
                                                 ┌────────────┴────────────┐
                                                 ▼                         ▼
                                          REST-API (FastAPI)            Grafana

Live (optional):  Bzzoiro Live API ──► Kafka Producer ──► Topic „bundesliga.live.events"
```

---

## Tech Stack

| Komponente       | Technologie                                  |
|------------------|----------------------------------------------|
| Datenquelle      | Bzzoiro Sports Data API (Bundesliga)         |
| Batch Ingestion  | Python (`requests`)                          |
| Batch Processing | Apache Spark (PySpark)                        |
| Object Store     | MinIO (Lakehouse)                            |
| Serving DB       | PostgreSQL                                    |
| Analytics/Scores | Python (Scouting-Score, Form-Index, Similarity) |
| REST-API         | FastAPI + Uvicorn                            |
| Dashboards       | Grafana (Auto-Provisioning)                  |
| Streaming        | Apache Kafka (Live-Event Producer)           |
| Orchestrierung   | `run_pipeline.py` (Python)                    |

---

## Quick Start

### Voraussetzungen

- **Python 3.11+**
- **Docker & Docker Compose** (`docker compose version`)
- **Java 11 oder 17 (JDK)** — wird von PySpark benötigt (`java -version`)

### 1. Repo klonen & Umgebung vorbereiten

```bash
git clone https://github.com/DPOrganisation/BigData_FussballScouting.git
cd BigData_FussballScouting

python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env               # danach BZZOIRO_API_TOKEN in .env eintragen
```

Token gibt es unter https://sports.bzzoiro.com/

### 2. Alles aufsetzen — ein Befehl

```bash
python run_pipeline.py
```

Das startet den Docker-Stack, wartet auf die Dienste und führt die komplette
Pipeline **in korrekter Reihenfolge mit Erfolgs-Gating** aus:

| # | Schritt | Skript |
|---|---|---|
| 0 | Docker-Stack starten & auf Postgres/Grafana warten | `docker compose up -d` |
| 1 | Rohdaten von der API holen | `ingestion/fetch_bundesliga.py` |
| 2 | Raw → Curated (Parquet) | `processing/spark_transform.py` |
| 3 | Curated → PostgreSQL | `processing/load_to_postgres.py` |
| 4 | Scouting-Scores + `player_season_stats`-View | `analytics/scouting_score.py` |
| 5 | Form-Index | `analytics/form_index.py` |
| 6 | Similarity-Scores | `analytics/similarity_score.py` |
| 7 | MinIO-Buckets anlegen & mit `raw`/`curated` befüllen | `processing/minio_sync.py` |
| 8 | Grafana einrichten (Datasource-UID setzen, Dashboard laden) | `tools/grafana_setup.py` |

Re-Runs sind idempotent (Ingestion-Cache + UPSERTs). Nützliche Flags:

```bash
python run_pipeline.py --force          # Rohdaten komplett neu laden
python run_pipeline.py --no-docker      # Stack läuft schon -> Schritt 0 überspringen
python run_pipeline.py --from score     # ab einem Schritt wieder einsteigen
python run_pipeline.py --skip-minio     # MinIO-Upload auslassen
python run_pipeline.py --skip-grafana   # Grafana-Schritt auslassen
```

> Ausführliche Anleitung inkl. Troubleshooting: **[docs/setup.md](docs/setup.md)**

---

> **Netzwerk:** Die Docker-Dienste sind standardmäßig nur auf dem eigenen Rechner
> (`127.0.0.1`) erreichbar. Für Zugriff aus dem Netzwerk `BIND_IP=0.0.0.0` in der
> `.env` setzen und vorher alle Standard-Passwörter ändern. Kafka, Kafka UI und
> Scout-Agent haben keine Anmeldung, daher nur in vertrauenswürdigen Netzen öffnen.

## REST-API (Scores)

Die API ist ein langlaufender Dienst und wird bewusst separat gestartet:

```bash
uvicorn api.scores:app --host 127.0.0.1 --port 8001
```

- Swagger UI: http://localhost:8001/docs
- Endpunkte: `GET /api/scores`, `GET /api/scores/{player_id}`,
  `GET /api/scores/player/{player_id}/history`, `GET /api/health`

Read-only Zugriff auf die berechneten Scores in PostgreSQL.

---

## Live-Streaming (optional)

Nur bei Live-Spieltagen relevant. Veröffentlicht Live-Events im 60-Sekunden-Takt
nach Kafka:

```bash
python ingestion/kafka_live_producer.py
```

Topic `bundesliga.live.events`, Kontrolle über die Kafka UI (http://localhost:8081).

---

## Web-Dashboard

`web/scouting_dashboard.html` ist eine eigenständige Übersichtsseite mit den
eingebetteten Grafana-Panels (Scouting Score, Vergleich, U23-Radar, Form …) und
einem Chat zum Scout-Agent. Einfach **im Browser öffnen** — der Host wird
automatisch erkannt (`localhost` bzw. die LAN-IP, wenn die Seite über HTTP
ausgeliefert wird).

Voraussetzung ist der laufende Stack (`python run_pipeline.py` bzw.
`docker compose up -d`): Grafana hat **Embedding aktiviert** (anonymer
Viewer-Zugriff) und der Scout-Agent läuft auf Port 5005.

---

## KI-Agent (Text-to-SQL)

`agent/scout_agent.py` übersetzt natürlichsprachige Scouting-Befehle regelbasiert
in SQL-Abfragen auf PostgreSQL — **ohne externes LLM, vollständig lokal**.
Guardrails stellen sicher, dass ausschließlich lesende `SELECT`-Abfragen laufen
(read-only Verbindung, keine Multi-Statements, keine schreibenden Keywords).

> **Läuft automatisch:** Der Agent startet als docker-compose-Service
> (`scout-agent`) zusammen mit dem Stack und ist unter
> `http://localhost:5005/ask?q=...` erreichbar. `agent/agent_api.py` (Flask) ist
> der REST-Wrapper, den der Chat im Web-Dashboard nutzt; der Container bringt
> Flask selbst mit.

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
| `Aehnliche Spieler zu <Name>` | Spielstil-Similarity |
| `U23-Spieler nach Toren` | Beste Talente (≤23) nach Toren |
| *(leere Eingabe)* | Beendet den Agenten |

**Beispiele:**

```
> Vergleiche Musiala und Wirtz
> Finde Spieler unter 21
> Alle Spieler aus Wolfsburg
> Aehnliche Spieler zu Gnabry
```

---

## Projektstruktur

```
run_pipeline.py        Orchestrator — richtet alles automatisch ein
ingestion/             fetch_bundesliga.py (Batch) · kafka_live_producer.py (Live)
processing/            spark_transform.py · load_to_postgres.py · minio_sync.py
analytics/             scouting_score.py · form_index.py · similarity_score.py
api/                   scores.py (FastAPI REST-API)
agent/                 scout_agent.py · agent_api.py (Text-to-SQL, Container)
tools/                 grafana_setup.py · grafana-dashboard-template.json
grafana/               Grafana-Provisioning (Datasource + Dashboard)
data/                  Rohdaten + kuratierte Tabellen (lokal, in .gitignore)
docs/                  Setup-Anleitung
docker-compose.yml     Alle Dienste lokal starten
requirements.txt       Python-Abhängigkeiten
.env.example           Umgebungsvariablen-Template
```

---

## Dienste & URLs

Vom Docker-Stack bereitgestellt (`docker compose up -d`):

| Dienst       | URL                     | Zugangsdaten            |
|--------------|-------------------------|-------------------------|
| Grafana      | http://localhost:3000   | admin / admin           |
| PostgreSQL   | localhost:5432          | scouting / scouting     |
| MinIO        | http://localhost:9001   | minioadmin / minioadmin |
| Kafka UI     | http://localhost:8081   | – (kein Login)          |
| Kafka Broker | localhost:9092          | –                       |

Separat gestartet: **REST-API** http://localhost:8001/docs (`uvicorn …`).

---

## Datenschutz / DSGVO

Es werden ausschließlich öffentlich verfügbare bzw. synthetische
Spielleistungsdaten verwendet. Es werden keine personenbezogenen Echtdaten im
Sinne der DSGVO verarbeitet. Die REST-API operiert ausschließlich lesend und hat
keinen Schreibzugriff auf die Datenbank.

---

## Team

Leonardo Berisha, Dennis Berisha, Enes Albayrak, Atilla Kahraman, Aras Sheikho
RedGold Football — FC Bayern / LAFC Joint Venture Data Scouting

## Rechtlicher Hinweis / Sperrvermerk

- [LICENSE](LICENSE)

Copyright (c) 2026 Enes Albayrak, Atilla Kahraman, Leonardo Berisha, Dennis Berisha, Aras Sheikho.
Alle Rechte vorbehalten.

Dieses Repository enthält Quellcode und Dokumente im Rahmen einer Prüfungsleistung an der Hochschule Hannover. 
Der Inhalt ist vertraulich. Jede Vervielfältigung, Verbreitung, Bearbeitung oder 
Verwertung außerhalb der gesetzlichen Grenzen des Urheberrechtes und der 
Prüfungsordnung bedarf der vorherigen schriftlichen Zustimmung des Autors. 
