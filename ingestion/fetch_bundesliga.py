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
"""

import os
import json
import time
import requests
from pathlib import Path
from urllib.parse import urljoin
from dotenv import load_dotenv

load_dotenv()

BASE_URL = "https://sports.bzzoiro.com/api/"
LEAGUE_ID = int(os.getenv("LEAGUE_ID", 5))
TZ = os.getenv("TIMEZONE", "Europe/Berlin")
SLEEP = 0.15

# Retry-Konfiguration
MAX_RETRIES = 3
RETRY_BACKOFF = [2, 5, 10]  # Sekunden Wartezeit pro Versuch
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
    "Accept": "application/json",
    "User-Agent": "bundesliga-scouting-ingestion/1.0",
}

OUTPUT_ROOT = Path("data/raw/bundesliga")
META_DIR = OUTPUT_ROOT / "meta"

session = requests.Session()
session.headers.update(HEADERS)

# Globales Gap-Tracking
_gaps: list[dict] = []


def _record_gap(context: str, url: str, params: dict = None):
    entry = {"context": context, "url": url, "params": params or {}}
    _gaps.append(entry)
    print(f"  [SKIP] {context} — {url} (params={params})")


# ------------------------------------------------------------------ helpers

def request_json(url: str, params: dict = None, context: str = "") -> dict | list | None:
    """
    HTTP GET mit Retry-Logik für 5xx/429.
    Gibt None zurück wenn alle Versuche scheitern (kein Crash).
    """
    for attempt in range(MAX_RETRIES):
        try:
            r = session.get(url, params=params, timeout=60)
            if r.status_code in RETRYABLE_CODES:
                wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
                print(f"  [RETRY {attempt + 1}/{MAX_RETRIES}] {r.status_code} — warte {wait}s — {url}")
                time.sleep(wait)
                continue
            r.raise_for_status()
            time.sleep(SLEEP)
            return r.json()
        except requests.exceptions.HTTPError as e:
            wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
            if attempt < MAX_RETRIES - 1:
                print(f"  [RETRY {attempt + 1}/{MAX_RETRIES}] {e} — warte {wait}s")
                time.sleep(wait)
            else:
                _record_gap(context or "request_json", url, params)
                return None
        except requests.exceptions.RequestException as e:
            wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
            if attempt < MAX_RETRIES - 1:
                print(f"  [RETRY {attempt + 1}/{MAX_RETRIES}] Verbindungsfehler {e} — warte {wait}s")
                time.sleep(wait)
            else:
                _record_gap(context or "request_json", url, params)
                return None
    _record_gap(context or "request_json", url, params)
    return None


def fetch_paginated(endpoint: str, params: dict = None, context: str = "") -> list:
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


# ------------------------------------------------------------------ steps

def step_league_meta() -> tuple[dict, list]:
    print("\n[1/7] Liga-Metadaten & Saisons ...")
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


def step_teams() -> tuple[list, list]:
    print("\n[2/7] Teams ...")
    teams = fetch_paginated("teams/", {"league": LEAGUE_ID}, context="teams/list")
    write_json(OUTPUT_ROOT / "teams" / "teams.json", teams)

    details = []
    for t in teams:
        tid = t["id"]
        detail = request_json(
            urljoin(BASE_URL, f"teams/{tid}/"),
            context=f"teams/detail/{tid}"
        )
        if detail is not None:
            details.append(detail)
    write_json(OUTPUT_ROOT / "teams" / "team_details.json", details)

    return teams, details


def step_players(teams: list) -> list:
    print("\n[3/7] Spieler pro Team ...")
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


def step_seasons(seasons: list, teams: list, players: list):
    print("\n[4/7] Events & Player-Stats pro Saison ...")
    event_ids_global = set()

    for season in seasons:
        sid = season["id"]
        name = season.get("name", str(sid))
        season_dir = OUTPUT_ROOT / "seasons" / str(sid)
        season_dir.mkdir(parents=True, exist_ok=True)
        print(f"  Saison: {name} (id={sid})")

        # Standings
        s = request_json(
            urljoin(BASE_URL, f"leagues/{LEAGUE_ID}/standings/"),
            {"season": sid},
            context=f"seasons/{sid}/standings"
        )
        if s is not None:
            write_json(season_dir / "standings.json", s)

        # Events (light)
        events = fetch_paginated(
            "events/",
            {"season": sid, "league": LEAGUE_ID, "tz": TZ},
            context=f"seasons/{sid}/events"
        )
        write_json(season_dir / "events.json", events)
        event_ids = {e["id"] for e in events if "id" in e}
        event_ids_global |= event_ids

        # Event-Details inkl. Shotmap, Lineups, Momentum, xG, Average Positions
        details = []
        for e in events:
            eid = e["id"]
            d = request_json(
                urljoin(BASE_URL, f"events/{eid}/"),
                {"tz": TZ, "full": "true"},
                context=f"seasons/{sid}/event_detail/{eid}"
            )
            if d is not None:
                details.append(d)
        write_json(season_dir / "event_details_full.json", details)

        # Player-Stats pro Team
        team_stats = {}
        for t in teams:
            tid = t["id"]
            stats = fetch_paginated(
                "player-stats/",
                {"team": tid, "tz": TZ},
                context=f"seasons/{sid}/player_stats_team/{tid}"
            )
            filtered = [s for s in stats if s.get("event", {}).get("id") in event_ids]
            team_stats[str(tid)] = filtered
        write_json(season_dir / "player_stats_by_team.json", team_stats)

        # Player-Stats pro Spieler
        player_stats = {}
        for p in players:
            pid = p.get("id")
            if not pid:
                continue
            stats = fetch_paginated(
                "player-stats/",
                {"player": pid, "tz": TZ},
                context=f"seasons/{sid}/player_stats_player/{pid}"
            )
            filtered = [s for s in stats if s.get("event", {}).get("id") in event_ids]
            if filtered:
                player_stats[str(pid)] = filtered
        write_json(season_dir / "player_stats_by_player.json", player_stats)


def step_live():
    print("\n[5/7] Live-Matches ...")
    live = fetch_paginated("live/", {"tz": TZ, "full": "true"}, context="live/matches")
    write_json(OUTPUT_ROOT / "live" / "live.json", live)


def step_predictions():
    print("\n[6/7] Predictions ...")
    preds = fetch_paginated(
        "predictions/",
        {"league": LEAGUE_ID, "tz": TZ},
        context="predictions"
    )
    write_json(OUTPUT_ROOT / "predictions" / "predictions.json", preds)


def step_manifest(seasons: list, teams: list, players: list):
    print("\n[7/7] Manifest schreiben ...")
    manifest = {
        "league_id": LEAGUE_ID,
        "league_name": "Bundesliga",
        "timezone": TZ,
        "source": BASE_URL,
        "seasons_fetched": [s["id"] for s in seasons],
        "teams_fetched": len(teams),
        "players_fetched": len(players),
        "storage": {
            "local_raw": str(OUTPUT_ROOT),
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
            "seasons/{id}/event_details_full.json  <- enthält shotmap, lineups, momentum, xg_per_minute, average_positions",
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
    print("=" * 60)
    print("Bundesliga Batch Ingestion — Bzzoiro Sports Data API")
    print("=" * 60)

    league, seasons = step_league_meta()
    teams, _ = step_teams()
    players = step_players(teams)
    step_seasons(seasons, teams, players)
    step_live()
    step_predictions()
    step_manifest(seasons, teams, players)

    print(f"\n{'=' * 60}")
    print(f"Fertig! Rohdaten unter: {OUTPUT_ROOT}")
    print(f"Naechster Schritt: Spark-Job ausfuehren (siehe docs/setup.md)")

    print_gap_report()


if __name__ == "__main__":
    main()
