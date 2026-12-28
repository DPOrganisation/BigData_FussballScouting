#!/usr/bin/env python3
"""
Bundesliga Scouting — End-to-End Pipeline Orchestrator
======================================================

Ein Befehl richtet die komplette Plattform ein:

    python run_pipeline.py

Ablauf:
    0. (optional) Docker-Stack starten + auf Postgres/Grafana warten
    1. ingestion/fetch_bundesliga.py      Rohdaten von der API holen
    2. processing/spark_transform.py      Raw -> Curated (Parquet)
    3. processing/load_to_postgres.py     Curated -> PostgreSQL
    4. analytics/scouting_score.py        Scores + player_season_stats View
    5. analytics/form_index.py            Form-Index   (braucht player_scores)
    6. analytics/similarity_score.py      Ähnlichkeit  (braucht player_season_stats)
    7. processing/minio_sync.py           Buckets anlegen + raw/curated hochladen
    8. Grafana einrichten (Datasource-UID im Dashboard setzen + verifizieren)

Wichtig zur Reihenfolge: scouting_score.py MUSS vor form_index.py und
similarity_score.py laufen — die beiden lesen Tabellen/Views, die
scouting_score.py erst erzeugt.

Jeder Schritt wird nur gestartet, wenn der vorherige erfolgreich war.
API-Server und Kafka-Producer laufen dauerhaft und werden bewusst NICHT
automatisch gestartet — die fertigen Befehle werden am Ende ausgegeben.

Flags:
    --no-docker        Schritt 0 überspringen (Stack läuft bereits)
    --skip-minio       MinIO-Sync überspringen
    --skip-grafana     Grafana-Einrichtung überspringen
    --force            Rohdaten neu laden (an fetch_bundesliga durchreichen)
    --from <step>      Ab diesem Schritt starten
                       (fetch|spark|postgres|score|form|similarity|minio|grafana)
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:
    print("[FEHLER] python-dotenv fehlt. Bitte: pip install -r requirements.txt")
    sys.exit(1)

REPO_ROOT = Path(__file__).resolve().parent
PY = sys.executable  # gleiche venv/Interpreter wie dieses Skript

# Pipeline-Schritte: (key, Anzeigename, Script, Extra-Args)
STEPS = [
    ("fetch",      "Rohdaten von API holen",        "ingestion/fetch_bundesliga.py", []),
    ("spark",      "Spark-Transformation",          "processing/spark_transform.py", []),
    ("postgres",   "In PostgreSQL laden",           "processing/load_to_postgres.py", []),
    ("score",      "Scouting-Scores berechnen",     "analytics/scouting_score.py", []),
    ("form",       "Form-Index berechnen",          "analytics/form_index.py", []),
    ("similarity", "Similarity-Scores berechnen",   "analytics/similarity_score.py", []),
]
STEP_KEYS = [s[0] for s in STEPS] + ["minio", "grafana"]


# --------------------------------------------------------------------- Helpers
def banner(text: str):
    print("\n" + "=" * 64)
    print(text)
    print("=" * 64)


def run_step(name: str, script: str, extra_args: list[str]) -> None:
    """Führt ein Pipeline-Skript aus. Bricht die Pipeline bei Fehler ab."""
    banner(f"▶  {name}  ({script})")
    start = time.time()
    cmd = [PY, str(REPO_ROOT / script), *extra_args]
    result = subprocess.run(cmd, cwd=REPO_ROOT)
    dur = time.time() - start
    if result.returncode != 0:
        print(f"\n[ABBRUCH] '{script}' ist fehlgeschlagen "
              f"(Exit-Code {result.returncode}) nach {dur:.1f}s.")
        print("Pipeline gestoppt. Behebe den Fehler und starte ggf. mit "
              f"'--from {next(k for k, _, s, _ in STEPS if s == script)}' neu.")
        sys.exit(result.returncode)
    print(f"\n[OK] '{name}' fertig in {dur:.1f}s.")


def docker_compose(*args: str) -> int:
    return subprocess.run(["docker", "compose", *args], cwd=REPO_ROOT).returncode


def wait_for_postgres(timeout: int = 90) -> bool:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    db   = os.getenv("POSTGRES_DB", "scouting")
    user = os.getenv("POSTGRES_USER", "scouting")
    pw   = os.getenv("POSTGRES_PASSWORD", "scouting")
    try:
        import psycopg2
    except ImportError:
        print("[WARN] psycopg2 fehlt — überspringe Postgres-Health-Check.")
        return True
    print(f"   Warte auf PostgreSQL ({host}:{port}) ...", end="", flush=True)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            conn = psycopg2.connect(host=host, port=port, dbname=db,
                                    user=user, password=pw, connect_timeout=3)
            conn.close()
            print(" erreichbar.")
            return True
        except Exception:
            print(".", end="", flush=True)
            time.sleep(3)
    print(" TIMEOUT.")
    return False


def wait_for_grafana(timeout: int = 90) -> bool:
    try:
        import requests
    except ImportError:
        print("[WARN] requests fehlt — überspringe Grafana-Health-Check.")
        return True
    url = "http://localhost:3000/api/health"
    print("   Warte auf Grafana (localhost:3000) ...", end="", flush=True)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if requests.get(url, timeout=3).status_code == 200:
                print(" erreichbar.")
                return True
        except Exception:
            pass
        print(".", end="", flush=True)
        time.sleep(3)
    print(" TIMEOUT.")
    return False


# --------------------------------------------------------------------- Stages
def prepare_grafana_files() -> None:
    """Dashboard mit korrekter Datasource-UID erzeugen, BEVOR Grafana startet,
    damit der Mount-Ordner beim Container-Start bereits die Datei enthält."""
    subprocess.run([PY, str(REPO_ROOT / "tools" / "grafana_setup.py")],
                   cwd=REPO_ROOT, check=True)


def stage_docker() -> None:
    banner("▶  Schritt 0 — Docker-Stack starten")
    if shutil.which("docker") is None:
        print("[FEHLER] 'docker' nicht gefunden. Installiere Docker oder nutze --no-docker.")
        sys.exit(1)
    # Dashboard vorab erzeugen, damit Provisioning es direkt findet
    prepare_grafana_files()
    if docker_compose("up", "-d") != 0:
        print("[FEHLER] 'docker compose up -d' fehlgeschlagen.")
        sys.exit(1)
    if not wait_for_postgres():
        print("[FEHLER] PostgreSQL wurde nicht rechtzeitig erreichbar.")
        sys.exit(1)
    wait_for_grafana()  # nicht blockierend kritisch — nur Hinweis bei Timeout


def stage_minio() -> None:
    banner("▶  Schritt 7 — MinIO-Buckets befüllen (raw + curated)")
    rc = subprocess.run([PY, str(REPO_ROOT / "processing" / "minio_sync.py")],
                        cwd=REPO_ROOT).returncode
    if rc != 0:
        print("[WARN] MinIO-Sync fehlgeschlagen — Pipeline läuft weiter "
              "(MinIO ist für DB/Dashboard nicht kritisch).")


def stage_grafana() -> None:
    banner("▶  Schritt 8 — Grafana einrichten")
    # Datei (neu) schreiben + per API verifizieren
    subprocess.run([PY, str(REPO_ROOT / "tools" / "grafana_setup.py"), "--verify"],
                   cwd=REPO_ROOT)


def check_prerequisites() -> None:
    if not os.getenv("BZZOIRO_API_TOKEN"):
        print("[FEHLER] BZZOIRO_API_TOKEN ist nicht gesetzt.")
        print("         Trage den Token in die .env ein (siehe .env.example).")
        sys.exit(1)
    if shutil.which("java") is None:
        print("[WARN] 'java' nicht gefunden — PySpark (Schritt 2) benötigt ein JDK "
              "(Java 11 oder 17). Installiere z. B. 'temurin-17-jdk' / 'openjdk-17'.")


# --------------------------------------------------------------------- Main
def main():
    parser = argparse.ArgumentParser(
        description="End-to-End Setup der Bundesliga-Scouting-Pipeline.")
    parser.add_argument("--no-docker", action="store_true",
                        help="Docker-Stack nicht starten (läuft bereits).")
    parser.add_argument("--skip-minio", action="store_true",
                        help="MinIO-Sync überspringen.")
    parser.add_argument("--skip-grafana", action="store_true",
                        help="Grafana-Einrichtung überspringen.")
    parser.add_argument("--force", action="store_true",
                        help="Rohdaten neu laden (an fetch_bundesliga durchreichen).")
    parser.add_argument("--from", dest="from_step", choices=STEP_KEYS, default=None,
                        help="Ab diesem Schritt starten.")
    args = parser.parse_args()

    load_dotenv(REPO_ROOT / ".env")

    banner("Bundesliga Scouting — Pipeline-Setup")
    print(f"Interpreter: {PY}")
    print(f"Repo:        {REPO_ROOT}")

    check_prerequisites()

    # Ab welchem Schritt starten?
    start_idx = 0
    run_minio = not args.skip_minio and args.from_step != "grafana"
    run_grafana = not args.skip_grafana
    if args.from_step:
        # minio/grafana liegen hinter den Batch-Schritten -> keine Batch-Schritte
        start_idx = min(STEP_KEYS.index(args.from_step), len(STEPS))

    t0 = time.time()

    # Schritt 0 — Docker (nur beim normalen Vollstart)
    if not args.no_docker and args.from_step is None:
        stage_docker()
    elif not args.no_docker and args.from_step:
        print("\n[Hinweis] --from gesetzt: Docker-Schritt wird übersprungen, "
              "Stack sollte bereits laufen.")

    # Schritte 1–6
    for key, name, script, extra in STEPS[start_idx:]:
        step_args = list(extra)
        if key == "fetch" and args.force:
            step_args.append("--force")
        run_step(name, script, step_args)

    # Schritt 7 — MinIO (nicht kritisch)
    if run_minio:
        stage_minio()

    # Schritt 8 — Grafana
    if run_grafana:
        stage_grafana()

    # ---------------------------------------------------------------- Abschluss
    total = time.time() - t0
    banner(f"✓  Setup abgeschlossen in {total:.1f}s")
    print("""
Nächste (dauerhaft laufende) Dienste — bei Bedarf in EIGENEN Terminals starten:

  REST-API (Scores):
      uvicorn api.scores:app --host 127.0.0.1 --port 8001
      ->  http://localhost:8001/docs

  Live-Streaming (optional, nur bei Spieltag):
      python ingestion/kafka_live_producer.py

Web-Dashboard (eingebettete Grafana-Panels + Scout-Agent-Chat):
      web/scouting_dashboard.html im Browser oeffnen

Dashboards & UIs:
  Grafana      http://localhost:3000   (admin / admin)   [Embedding aktiv]
  Scout-Agent  http://localhost:5005   (laeuft als Container-Service)
  Kafka UI     http://localhost:8081   (kein Login)
  MinIO        http://localhost:9001   (minioadmin / minioadmin)
""")


if __name__ == "__main__":
    main()
