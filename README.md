# Bundesliga Scouting Plattform — Big Data

Datengetriebene Scouting-Plattform für die Deutsche Bundesliga.
Daten kommen von [Bzzoiro Sports Data API](https://sports.bzzoiro.com/leagues/5/).

## Stack

| Komponente | Technologie |
|---|---|
| Datenquelle | Bzzoiro Sports Data API (Bundesliga) |
| Batch Ingestion | Python + Spark |
| Streaming | Apache Kafka |
| Storage | MinIO (Lakehouse Object Store) |
| Processing | Apache Spark |
| Serving DB | PostgreSQL |
| Analytics | Apache Superset |
| Monitoring | Grafana |
| KI-Agent | tbd |

## Quick Start

```bash
git clone https://github.com/Pavex53/BigData_FussballScouting.git
cd BigData_FussballScouting
pip install -r requirements.txt
cp .env.example .env              # Token eintragen!
docker-compose up -d
python ingestion/fetch_bundesliga.py
python processing/spark_transform.py
```

Detaillierte Anleitung: [docs/setup.md](docs/setup.md)

## Projektstruktur

```
ingestion/          Daten von API holen (Batch + Kafka Streaming)
processing/         Spark-Jobs (Transform, KPIs, Features)
data/               Rohdaten + kuratierte Tabellen (lokal, in .gitignore)
docs/               Setup-Anleitungen
docker-compose.yml  Alle Services lokal starten
requirements.txt    Python-Abhängigkeiten
.env.example        Umgebungsvariablen-Template
```

## Team

Leonardo Berisha, Dennis Berisha, Enes Albayrak, Arilla Kahraman, Aras Sheikho
RedGold Football — FC Bayern / LAFC Joint Venture Data Scouting
