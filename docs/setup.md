# Setup-Anleitung — Bundesliga Scouting Plattform

Diese Anleitung beschreibt, wie ihr die komplette Plattform lokal aufsetzt.
Der gesamte Ablauf ist **automatisiert** — ein einziges Skript
(`run_pipeline.py`) startet den Docker-Stack, lädt die Daten, berechnet alle
Scores und richtet Grafana ein.

---

## Voraussetzungen

- **Python 3.11+**
- **Docker & Docker Compose** (`docker compose version` muss funktionieren)
- **Java 11 oder 17 (JDK)** — wird von **PySpark** (Schritt 2) benötigt.
  Prüfen mit `java -version`. Ohne Java schlägt die Spark-Transformation fehl.
  - Arch/Manjaro: `sudo pacman -S jdk17-openjdk`
  - Debian/Ubuntu: `sudo apt install openjdk-17-jdk`
  - macOS: `brew install openjdk@17`
- **Git**

---

## 1. Repository klonen & Python-Umgebung

```bash
git clone https://github.com/DPOrganisation/BigData_FussballScouting.git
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

> Die übrigen Werte (Postgres `scouting/scouting`, Kafka, MinIO) sind bereits
> auf die Docker-Defaults gesetzt und müssen normalerweise nicht angepasst werden.

---

## 3. Alles automatisch aufsetzen — ein Befehl

```bash
python run_pipeline.py
```

Das Skript erledigt der Reihe nach:

| # | Aktion | Skript |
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

Jeder Schritt startet **nur, wenn der vorherige erfolgreich war**. Bricht ein
Schritt ab, stoppt die Pipeline mit einer klaren Fehlermeldung.

> **Wichtig zur Reihenfolge:** `scouting_score.py` läuft **vor** `form_index.py`
> und `similarity_score.py`. Die beiden lesen die Tabelle `player_scores` bzw.
> die View `player_season_stats`, die `scouting_score.py` erst erzeugt.

### Nützliche Flags

```bash
python run_pipeline.py --force          # Rohdaten komplett neu laden
python run_pipeline.py --no-docker      # Docker-Stack läuft schon -> Schritt 0 überspringen
python run_pipeline.py --skip-minio     # MinIO-Upload auslassen
python run_pipeline.py --skip-grafana   # Grafana-Schritt auslassen
python run_pipeline.py --from score      # Ab einem Schritt wieder einsteigen
                                        # (fetch|spark|postgres|score|form|similarity|minio|grafana)
```

---

## 4. Dienste & URLs

Nach `docker compose up -d` (bzw. nach Schritt 0) laufen:

| Service      | URL                       | Login                   |
|---|---|---|
| Grafana      | http://localhost:3000     | admin / admin           |
| PostgreSQL   | localhost:5432            | scouting / scouting     |
| Kafka UI     | http://localhost:8081     | – (kein Login)           |
| MinIO        | http://localhost:9001     | minioadmin / minioadmin |
| Kafka Broker | localhost:9092            | —                       |

---

## 5. REST-API starten (dauerhafter Dienst)

Die API ist ein **langlaufender Server** und wird vom Setup-Skript bewusst
**nicht** automatisch gestartet. In einem eigenen Terminal:

```bash
uvicorn api.scores:app --host 127.0.0.1 --port 8001
```

- Swagger UI:  http://localhost:8001/docs
- Beispiele:   `/api/scores`, `/api/scores/{player_id}`, `/api/health`

---

## 6. Grafana — Dashboard

Grafana ist **vollautomatisch eingerichtet** (Auto-Provisioning):

- Die PostgreSQL-Datasource wird beim Start aus
  `grafana/provisioning/datasources/postgres.yml` angelegt — mit der **festen
  UID `scouting_postgres`**.
- `tools/grafana_setup.py` schreibt das exportierte Dashboard
  (`tools/grafana-dashboard-template.json`) so um, dass alle Panels genau auf
  diese UID zeigen, und legt es unter `grafana/dashboards/scouting-panel.json`
  ab. Der File-Provider lädt es automatisch.

Einfach http://localhost:3000 öffnen → Dashboard **„Scouting Panel"**.

---

## 7. Kafka Streaming — Live-Events (optional)

Nur bei Live-Spieltagen relevant. In einem eigenen Terminal:

```bash
python ingestion/kafka_live_producer.py
```

Schreibt Live-Events alle 60 Sekunden in das Topic `bundesliga.live.events`.
Kontrolle über die Kafka UI: http://localhost:8081

---

## 8. MinIO — Object Storage (Lakehouse)

Läuft **vollautomatisch** als Schritt 7 der Pipeline (`processing/minio_sync.py`):

- Legt die Buckets `scouting-raw` und `scouting-curated` an, falls sie fehlen.
- Lädt die lokalen Daten hoch — `data/raw/` → `scouting-raw`,
  `data/curated/` → `scouting-curated` (Verzeichnisstruktur bleibt als
  Objekt-Schlüssel erhalten).
- Idempotent: bereits vorhandene, unveränderte Objekte werden übersprungen.

Manuell aufrufbar: `python processing/minio_sync.py`.
Buckets/Objekte einsehen: http://localhost:9001 (minioadmin / minioadmin).

> Bucket-Namen und Zugang sind über `.env` konfigurierbar
> (`MINIO_BUCKET_RAW`, `MINIO_BUCKET_CURATED`, `MINIO_ENDPOINT`, …).

---

## 9. Web-Dashboard & KI-Agent

> **Netzwerk:** Die Docker-Dienste sind standardmäßig nur auf dem eigenen Rechner
> (`127.0.0.1`) erreichbar. Für Zugriff aus dem Netzwerk `BIND_IP=0.0.0.0` in der
> `.env` setzen und vorher alle Standard-Passwörter ändern. Kafka, Kafka UI und
> Scout-Agent haben keine Anmeldung, daher nur in vertrauenswürdigen Netzen öffnen.

**Web-Dashboard:** `web/scouting_dashboard.html` einfach im Browser öffnen —
es bettet die Grafana-Panels per `<iframe>` ein und bietet unten rechts einen
Chat zum Scout-Agent. Der Host wird automatisch erkannt (`localhost` bzw. die
LAN-IP, wenn die Seite über HTTP ausgeliefert wird). Damit die Panels ohne Login
rendern, ist im Grafana-Container **Embedding aktiviert** (anonymer
Viewer-Zugriff, `GF_AUTH_ANONYMOUS_ENABLED` + `GF_SECURITY_ALLOW_EMBEDDING`).

**KI-Agent:** `agent/scout_agent.py` ist ein lokaler, **read-only**
Text-to-SQL-Agent (regelbasiert, ohne externes LLM). Er läuft als
docker-compose-Service **`scout-agent`** automatisch mit dem Stack und ist über
`agent/agent_api.py` (Flask) unter `http://localhost:5005/ask?q=...` erreichbar —
genau das nutzt der Chat im Web-Dashboard. Beispielbefehle stehen im README.

---

## Datenfluss / Verzeichnisse

```
Bzzoiro API ──► data/raw/bundesliga/ ──► (Spark) ──► data/curated/ ──► PostgreSQL ──► API + Grafana
                       └───────────────────────────────────┴──► MinIO (scouting-raw / scouting-curated)
```

```
data/raw/bundesliga/
  meta/          Liga, Saisons, Standings, Manifest
  teams/         Team-Liste & Detail-Infos
  players/       Alle Spieler pro Team
  seasons/{id}/  Events, Event-Details (Shotmap, xG, Lineups), Player-Stats
  live/          Live-Match-Daten
  predictions/   Match-Vorhersagen

data/curated/
  players/  teams/  standings/
  matches/{season_id}/
  player_match_stats/{season_id}/
```

PostgreSQL-Tabellen (Serving Layer):
`players`, `teams`, `standings`, `matches`, `player_match_stats`,
`player_scores`, `player_form`, `player_similarity` sowie die View
`player_season_stats`.

---

## Tipps

- **Re-Runs sind idempotent.** `fetch_bundesliga.py` überspringt bereits
  geladene Dateien, das Postgres-Laden und die Analytics nutzen UPSERTs.
  Ein zweiter `python run_pipeline.py`-Lauf macht also nichts kaputt.
- **Alles neu laden:** `python run_pipeline.py --force` (ignoriert den
  Datei-Cache der Ingestion).
- **Gezielt wieder einsteigen:** Wenn z. B. nur das Postgres-Laden gehakt hat,
  spart `python run_pipeline.py --from postgres` den langen API-Download.
- **Logs ansehen:** `docker compose logs -f grafana` (bzw. `postgres`, `kafka`).
- **`.env` niemals committen!** Nur `.env.example` gehört ins Repo
  (`.env` und `data/` stehen in `.gitignore`).