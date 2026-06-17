#!/usr/bin/env python3
"""
Batch Ingestion Script — Bzzoiro Sports Data API
Bundesliga (League ID 5)

Speichert alle Rohdaten als JSON im lokalen Staging-Ordner
sowie optional in MinIO (scouting-raw bucket).

Voraussetzungen:
    pip install requests python-dotenv minio

Start:
    cp .env.example .env       # Token eintragen!
    python ingestion/fetch_bundesliga.py

Performance-Tuning via .env:
    WORKERS=20       # parallele Threads (default: 20)
    SLEEP=0          # Pause zwischen Requests in Sekunden (default: 0)
"""

import os
import json
import time
import threading
import argparse
import requests
from pathlib import Path
from urllib.parse import urljoin
from concurrent.futures import ThreadPoolExecutor, as_completed
from dotenv import load_dotenv

load_dotenv()

BASE_URL    = "https://sports.bzzoiro.com/api/"
LEAGUE_ID  = int(os.getenv("LEAGUE_ID", 5))
TZ         = os.getenv("TIMEZONE", "Europe/Berlin")
SLEEP      = float(os.getenv("SLEEP", 0))
WORKERS    = int(os.getenv("WORKERS", 20))

# Retry-Konfiguration
MAX_RETRIES    = 3
RETRY_BACKOFF  = [2, 5, 10]
RETRYABLE_CODES = {429, 500, 502, 503, 504}

API_TOKEN = os.getenv("BZZOIRO_API_TOKEN", "")
if not API_TOKEN:
    raise SystemExit(
        "FEHLER: BZZOIRO_API_TOKEN nicht gesetzt.\n"
        "1. Kopiere .env.example zu .env\n"
        "2. Trage deinen Token ein"
    )

HEADERS = {
    "Authorization": f"Token {API_TOKEN}",
    "Accept":        "application/json",
    "User-Agent":    "bundesliga-scouting-ingestion/1.0",
}

OUTPUT_ROOT = Path("data/raw/bundesliga")
META_DIR    = OUTPUT_ROOT / "meta"

# Thread-safe Session Factory: jeder Thread bekommt seine eigene Session
_thread_local = threading.local()

def get_session() -> requests.Session:
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.headers.update(HEADERS)
        _thread_local.session = s
    return _thread_local.session

# Globales Gap-Tracking (thread-safe)
_gaps: list[dict] = []
_gaps_lock = threading.Lock()

def _record_gap(context: str, url: str, params: dict = None):
    entry = {"context": context, "url": url, "params": params or {}}
    with _gaps_lock:
        _gaps.append(entry)
    print(f"  [SKIP] {context} — {url}")


# ------------------------------------------------------------------ helpers

def request_json(url: str, params: dict = None, context: str = "") -> dict | list | None:
    """HTTP GET mit Retry. Thread-safe. Gibt None bei dauerhaftem Fehler."""
    session = get_session()
    for attempt in range(MAX_RETRIES):
        try:
            r = session.get(url, params=params, timeout=60)
            if r.status_code in RETRYABLE_CODES:
                wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
                print(f"  [RETRY {attempt+1}/{MAX_RETRIES}] {r.status_code} — warte {wait}s — {url}")
                time.sleep(wait)
                continue
            r.raise_for_status()
            if SLEEP > 0:
                time.sleep(SLEEP)
            return r.json()
        except requests.exceptions.HTTPError as e:
            wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
            if attempt < MAX_RETRIES - 1:
                print(f"  [RETRY {attempt+1}/{MAX_RETRIES}] {e} — warte {wait}s")
                time.sleep(wait)
            else:
                _record_gap(context or "unknown", url, params)
                return None
        except requests.exceptions.RequestException as e:
            wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
            if attempt < MAX_RETRIES - 1:
                print(f"  [RETRY {attempt+1}/{MAX_RETRIES}] Verbindungsfehler — warte {wait}s")
                time.sleep(wait)
            else:
                _record_gap(context or "unknown", url, params)
                return None
    _record_gap(context or "unknown", url, params)
    return None


def fetch_paginated(endpoint: str, params: dict = None, context: str = "") -> list:
    """Paginiert sequentiell (nächste Seite hängt von vorheriger ab)."""
    params = dict(params or {})
    url = urljoin(BASE_URL, endpoint.lstrip("/"))
    results = []
    while url:
        data = request_json(url, params, context=context or endpoint)
        if data is None:
            break
        if isinstance(data, dict) and "results" in data:
            results.extend(data.get("results", []))
            url = data.get("next")
            params = None
        else:
            return data if isinstance(data, list) else [data]
    return results


def write_json(path: Path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    print(f"  [OK] {path}")


def load_json(path: Path) -> dict | list | None:
    if path.exists():
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    return None


def parallel_fetch(tasks: list[dict], key_fn, context_prefix: str) -> dict:
    """
    Führt mehrere request_json-Calls parallel aus.

    tasks: Liste von {"key": ..., "url": ..., "params": ...}
    Gibt Dict {key: result} zurück. None-Ergebnisse werden weggelassen.
    """
    results = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        future_map = {
            pool.submit(
                request_json,
                t["url"],
                t.get("params"),
                f"{context_prefix}/{t['key']}"
            ): t["key"]
            for t in tasks
        }
        for future in as_completed(future_map):
            key = future_map[future]
            data = future.result()
            if data is not None:
                results[key] = data
    return results


def parallel_fetch_list(tasks: list[dict], context_prefix: str) -> list:
    """
    Wie parallel_fetch, gibt aber eine Liste zurück (Reihenfolge nicht garantiert).
    tasks: Liste von {"key": ..., "url": ..., "params": ...}
    """
    return list(parallel_fetch(tasks, lambda t: t["key"], context_prefix).values())


# ------------------------------------------------------------------ steps

def step_league_meta(force: bool = False) -> tuple[dict, list]:
    print("\n[1/7] Liga-Metadaten & Saisons ...")
    if not force:
        league  = load_json(META_DIR / "league.json")
        seasons = load_json(META_DIR / "seasons.json")
        if league and seasons:
            print("  [CACHE] Bereits vorhanden, überspringe API-Calls.")
            return league, seasons
    leagues = fetch_paginated("leagues/", context="league_meta/leagues")
    league = next((l for l in leagues if l.get("id") == LEAGUE_ID), None)
    if not league:
        raise RuntimeError(f"Liga {LEAGUE_ID} nicht gefunden")
    write_json(META_DIR / "league.json", league)

    seasons = fetch_paginated("seasons/", {"league": LEAGUE_ID}, context="league_meta/seasons")
    write_json(META_DIR / "seasons.json", seasons)

    standings_current = request_json(
        urljoin(BASE_URL, f"leagues/{LEAGUE_ID}/standings/"),
        context="league_meta/standings_current"
    )
    if standings_current is not None:
        write_json(META_DIR / "standings_current.json", standings_current)

    return league, seasons


def step_teams(force: bool = False) -> tuple[list, list]:
    print("\n[2/7] Teams ...")
    if not force:
        teams   = load_json(OUTPUT_ROOT / "teams" / "teams.json")
        details = load_json(OUTPUT_ROOT / "teams" / "team_details.json")
        if teams and details:
            print("  [CACHE] Bereits vorhanden, überspringe API-Calls.")
            return teams, details
    teams = fetch_paginated("teams/", {"league": LEAGUE_ID}, context="teams/list")
    write_json(OUTPUT_ROOT / "teams" / "teams.json", teams)

    # Team-Details parallel
    tasks = [
        {"key": t["id"], "url": urljoin(BASE_URL, f"teams/{t['id']}/"), "params": None}
        for t in teams
    ]
    detail_map = parallel_fetch(tasks, lambda t: t["key"], "teams/detail")
    details = list(detail_map.values())
    write_json(OUTPUT_ROOT / "teams" / "team_details.json", details)

    return teams, details


def step_players(teams: list, force: bool = False) -> list:
    print("\n[3/7] Spieler pro Team ...")
    if not force:
        all_players = load_json(OUTPUT_ROOT / "players" / "players.json")
        if all_players:
            print("  [CACHE] Bereits vorhanden, überspringe API-Calls.")
            return all_players
    # Teams-Spieler sequentiell (paginiert, Reihenfolge wichtig)
    all_players, seen, by_team = [], set(), {}
    for team in teams:
        tid = team["id"]
        players = fetch_paginated("players/", {"team": tid}, context=f"players/team/{tid}")
        by_team[str(tid)] = players
        for p in players:
            pid = p.get("id")
            if pid not in seen:
                all_players.append(p)
                seen.add(pid)
    write_json(OUTPUT_ROOT / "players" / "players_by_team.json", by_team)
    write_json(OUTPUT_ROOT / "players" / "players.json", all_players)
    return all_players


def step_seasons(seasons: list, teams: list, players: list, force: bool = False):
    print(f"\n[4/7] Events & Player-Stats pro Saison ... ({WORKERS} parallele Threads)")

    for season in seasons:
        sid  = season["id"]
        name = season.get("name", str(sid))
        season_dir = OUTPUT_ROOT / "seasons" / str(sid)
        season_dir.mkdir(parents=True, exist_ok=True)
        print(f"  Saison: {name} (id={sid})")
        if not force and (season_dir / "event_details_full.json").exists():
            print(f"  [CACHE] Saison {name} — überspringe (bereits vorhanden)")
            continue

        # Standings
        s = request_json(
            urljoin(BASE_URL, f"leagues/{LEAGUE_ID}/standings/"),
            {"season": sid},
            context=f"seasons/{sid}/standings"
        )
        if s is not None:
            write_json(season_dir / "standings.json", s)

        # Events
        events = fetch_paginated(
            "events/",
            {"season": sid, "league": LEAGUE_ID, "tz": TZ},
            context=f"seasons/{sid}/events"
        )
        write_json(season_dir / "events.json", events)
        event_ids = {e["id"] for e in events if "id" in e}

        # Event-Details PARALLEL
        print(f"    → {len(events)} Events parallel laden ...")
        tasks = [
            {
                "key": e["id"],
                "url": urljoin(BASE_URL, f"events/{e['id']}/"),
                "params": {"tz": TZ, "full": "true"}
            }
            for e in events
        ]
        detail_map = parallel_fetch(tasks, lambda t: t["key"], f"seasons/{sid}/event_detail")
        details = list(detail_map.values())
        write_json(season_dir / "event_details_full.json", details)

        # Player-Stats pro Team PARALLEL
        print(f"    → {len(teams)} Teams player-stats parallel laden ...")
        team_tasks = [
            {
                "key": str(t["id"]),
                "url": urljoin(BASE_URL, "player-stats/"),
                "params": {"team": t["id"], "tz": TZ}
            }
            for t in teams
        ]
        # Paginierung pro Team sequentiell, aber Teams untereinander parallel
        def fetch_team_stats(t):
            tid = t["id"]
            stats = fetch_paginated(
                "player-stats/",
                {"team": tid, "tz": TZ},
                context=f"seasons/{sid}/player_stats_team/{tid}"
            )
            filtered = [s for s in stats if s.get("event", {}).get("id") in event_ids]
            return str(tid), filtered

        team_stats = {}
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            futures = {pool.submit(fetch_team_stats, t): t for t in teams}
            for future in as_completed(futures):
                tid_str, filtered = future.result()
                team_stats[tid_str] = filtered
        write_json(season_dir / "player_stats_by_team.json", team_stats)

        # Player-Stats pro Spieler PARALLEL
        players_with_id = [p for p in players if p.get("id")]
        print(f"    → {len(players_with_id)} Spieler player-stats parallel laden ...")

        def fetch_player_stats(p):
            pid = p["id"]
            stats = fetch_paginated(
                "player-stats/",
                {"player": pid, "tz": TZ},
                context=f"seasons/{sid}/player_stats_player/{pid}"
            )
            filtered = [s for s in stats if s.get("event", {}).get("id") in event_ids]
            return str(pid), filtered

        player_stats = {}
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            futures = {pool.submit(fetch_player_stats, p): p for p in players_with_id}
            for future in as_completed(futures):
                pid_str, filtered = future.result()
                if filtered:
                    player_stats[pid_str] = filtered
        write_json(season_dir / "player_stats_by_player.json", player_stats)


def step_live(force: bool = False):
    print("\n[5/7] Live-Matches ...")
    if not force and (OUTPUT_ROOT / "live" / "live.json").exists():
        print("  [CACHE] Bereits vorhanden, überspringe API-Calls.")
        return
    live = fetch_paginated("live/", {"tz": TZ, "full": "true"}, context="live/matches")
    write_json(OUTPUT_ROOT / "live" / "live.json", live)


def step_predictions(force: bool = False):
    print("\n[6/7] Predictions ...")
    if not force and (OUTPUT_ROOT / "predictions" / "predictions.json").exists():
        print("  [CACHE] Bereits vorhanden, überspringe API-Calls.")
        return
    preds = fetch_paginated(
        "predictions/",
        {"league": LEAGUE_ID, "tz": TZ},
        context="predictions"
    )
    write_json(OUTPUT_ROOT / "predictions" / "predictions.json", preds)


def step_manifest(seasons: list, teams: list, players: list):
    print("\n[7/7] Manifest schreiben ...")
    manifest = {
        "league_id":      LEAGUE_ID,
        "league_name":    "Bundesliga",
        "timezone":       TZ,
        "source":         BASE_URL,
        "workers":        WORKERS,
        "seasons_fetched": [s["id"] for s in seasons],
        "teams_fetched":  len(teams),
        "players_fetched": len(players),
        "storage": {
            "local_raw":        str(OUTPUT_ROOT),
            "minio_raw_bucket": "scouting-raw",
            "minio_path_prefix": "bundesliga/",
            "next_step": "Spark-Job liest data/raw/bundesliga/** und schreibt kuratierte Parquet/Iceberg-Tabellen nach scouting-curated/"
        },
        "datasets": [
            "meta/league.json",
            "meta/seasons.json",
            "meta/standings_current.json",
            "teams/teams.json",
            "teams/team_details.json",
            "players/players.json",
            "players/players_by_team.json",
            "seasons/{id}/events.json",
            "seasons/{id}/event_details_full.json",
            "seasons/{id}/player_stats_by_team.json",
            "seasons/{id}/player_stats_by_player.json",
            "live/live.json",
            "predictions/predictions.json"
        ]
    }
    write_json(META_DIR / "manifest.json", manifest)


def print_gap_report():
    print(f"\n{'=' * 60}")
    if not _gaps:
        print("Gap-Report: Keine Lücken — alles erfolgreich geladen.")
    else:
        print(f"Gap-Report: {len(_gaps)} Lücke(n) nach {MAX_RETRIES}x Retry übersprungen:")
        for i, g in enumerate(_gaps, 1):
            print(f"  [{i}] Context: {g['context']}")
            print(f"       URL:     {g['url']}")
            if g["params"]:
                print(f"       Params:  {g['params']}")
        gap_path = META_DIR / "gaps.json"
        gap_path.parent.mkdir(parents=True, exist_ok=True)
        with gap_path.open("w", encoding="utf-8") as f:
            json.dump(_gaps, f, ensure_ascii=False, indent=2)
        print(f"\n  Lücken gespeichert unter: {gap_path}")
    print("=" * 60)


# ------------------------------------------------------------------ main

def main():
    parser = argparse.ArgumentParser(description="Bundesliga Batch Ingestion — Bzzoiro Sports Data API")
    parser.add_argument("--force", action="store_true", help="Alle Daten neu laden, auch wenn bereits vorhanden")
    args = parser.parse_args()
    force = args.force

    print("=" * 60)
    print("Bundesliga Batch Ingestion — Bzzoiro Sports Data API")
    print(f"Konfiguration: WORKERS={WORKERS}, SLEEP={SLEEP}s, MAX_RETRIES={MAX_RETRIES}, FORCE={force}")
    print("=" * 60)

    league, seasons = step_league_meta(force)
    teams, _        = step_teams(force)
    players         = step_players(teams, force)
    step_seasons(seasons, teams, players, force)
    step_live(force)
    step_predictions(force)
    step_manifest(seasons, teams, players)

    print(f"\n{'=' * 60}")
    print(f"Fertig! Rohdaten unter: {OUTPUT_ROOT}")
    print(f"Naechster Schritt: Spark-Job ausfuehren (siehe docs/setup.md)")

    print_gap_report()


if __name__ == "__main__":
    main()
