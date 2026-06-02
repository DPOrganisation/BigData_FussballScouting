#!/usr/bin/env python3
"""
Spark Batch Processing Job
Liest Raw-JSON aus data/raw/bundesliga/
und schreibt kuratierte Parquet-Tabellen nach data/curated/

Voraussetzungen (lokal ohne Cluster):
    pip install pyspark python-dotenv
    oder: via docker (siehe docs/setup.md)

Start:
    python processing/spark_transform.py
"""

import os
import json
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, explode, lit, when
except ImportError:
    raise SystemExit(
        "PySpark nicht installiert.\n"
        "Installiere mit: pip install pyspark\n"
        "oder starte via Docker (siehe docs/setup.md)"
    )

RAW = Path("data/raw/bundesliga")
CURATED = Path("data/curated")
CURATED.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("BundesligaScoutingTransform")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def load_json(path: Path):
    return spark.read.option("multiline", "true").json(str(path))


def transform_players():
    df = load_json(RAW / "players" / "players.json")
    (
        df.select(
            col("id").cast("long").alias("player_id"),
            col("name"),
            col("position"),
            col("specific_position"),
            col("jersey_number"),
            col("date_of_birth"),
            col("nationality"),
            col("height"),
            col("weight"),
            col("preferred_foot"),
            col("market_value"),
            col("contract_until"),
            col("availability"),
            col("injury_type"),
            col("injury_expected_return"),
            col("current_team.id").alias("team_id"),
            col("current_team.name").alias("team_name"),
        )
        .write.mode("overwrite")
        .parquet(str(CURATED / "players"))
    )
    print("  [OK] players")


def transform_teams():
    df = load_json(RAW / "teams" / "teams.json")
    (
        df.select(
            col("id").cast("long").alias("team_id"),
            col("name"),
            col("short_name"),
            col("country"),
        )
        .write.mode("overwrite")
        .parquet(str(CURATED / "teams"))
    )
    print("  [OK] teams")


def transform_standings():
    # Echte Feldstruktur:
    # { position, team (str), team_id, played, won, drawn, lost, gf, ga, gd, pts,
    #   xgf, xga, xgd, xg_games, form, live }
    path = RAW / "meta" / "standings_current.json"
    raw = json.loads(path.read_text(encoding="utf-8"))

    entries = raw.get("standings", [])
    if entries and isinstance(entries[0], list):
        entries = entries[0]

    rows = [
        {
            "position":        e.get("position"),
            "team_id":         str(e.get("team_id", "")),
            "team_name":       e.get("team", ""),
            "played":          e.get("played"),
            "wins":            e.get("won"),
            "draws":           e.get("drawn"),
            "losses":          e.get("lost"),
            "goals_for":       e.get("gf"),
            "goals_against":   e.get("ga"),
            "goal_difference": e.get("gd"),
            "points":          e.get("pts"),
            "xgf":             e.get("xgf"),
            "xga":             e.get("xga"),
            "xgd":             e.get("xgd"),
            "form":            e.get("form"),
        }
        for e in entries
    ]

    if not rows:
        print("  [SKIP] standings — keine Eintraege gefunden")
        return

    df = spark.createDataFrame(rows)
    df.write.mode("overwrite").parquet(str(CURATED / "standings"))
    print("  [OK] standings")


def transform_events(season_id: str):
    # Echte Feldstruktur:
    # { id, league, season{id,name,year}, home_team(str), away_team(str),
    #   home_team_obj{id,...}, away_team_obj{id,...}, event_date,
    #   round_number, round_name, status,
    #   home_score(int), away_score(int) }
    # xg nicht vorhanden
    season_dir = RAW / "seasons" / season_id
    df = load_json(season_dir / "event_details_full.json")
    (
        df.select(
            col("id").cast("long").alias("match_id"),
            col("season.id").cast("long").alias("season_id"),
            col("home_team_obj.id").alias("home_team_id"),
            col("home_team").alias("home_team_name"),
            col("away_team_obj.id").alias("away_team_id"),
            col("away_team").alias("away_team_name"),
            col("status"),
            col("event_date"),
            col("round_number"),
            col("round_name"),
            col("home_score").cast("int").alias("home_goals"),
            col("away_score").cast("int").alias("away_goals"),
        )
        .write.mode("overwrite")
        .parquet(str(CURATED / "matches" / season_id))
    )
    print(f"  [OK] matches season {season_id}")


def transform_player_stats(season_id: str):
    season_dir = RAW / "seasons" / season_id
    path = season_dir / "player_stats_by_player.json"
    if not path.exists():
        return
    raw = json.loads(path.read_text(encoding="utf-8"))
    rows = []
    for pid, stats in raw.items():
        for s in stats:
            rows.append(s)
    if not rows:
        return
    df = spark.createDataFrame(rows)
    (
        df.select(
            col("player.id").cast("long").alias("player_id"),
            col("player.name").alias("player_name"),
            col("event.id").cast("long").alias("match_id"),
            col("team.id").alias("team_id"),
            col("minutes_played").cast("int"),
            col("rating").cast("double"),
            col("goals").cast("int"),
            col("assists").cast("int"),
            col("expected_goals").alias("xg").cast("double"),
            col("expected_assists").alias("xa").cast("double"),
            col("shots").cast("int"),
            col("shots_on_target").cast("int"),
            col("passes").cast("int"),
            col("accurate_passes").cast("int"),
            col("key_passes").cast("int"),
            col("crosses").cast("int"),
            col("long_balls").cast("int"),
            col("dribble_attempts").cast("int"),
            col("dribbles_succeeded").cast("int"),
            col("duels_total").cast("int"),
            col("duels_won").cast("int"),
            col("aerials_total").cast("int"),
            col("aerials_won").cast("int"),
            col("tackles").cast("int"),
            col("interceptions").cast("int"),
            col("clearances").cast("int"),
            col("recoveries").cast("int"),
            col("fouls_committed").cast("int"),
            col("fouls_suffered").cast("int"),
            col("yellow_cards").cast("int"),
            col("red_cards").cast("int"),
            col("touches").cast("int"),
            col("saves").cast("int"),
        )
        .write.mode("overwrite")
        .parquet(str(CURATED / "player_match_stats" / season_id))
    )
    print(f"  [OK] player_match_stats season {season_id}")


def main():
    print("=" * 60)
    print("Spark Batch Transform — Bundesliga Scouting")
    print("=" * 60)

    print("\nTransformiere Stammdaten ...")
    transform_players()
    transform_teams()
    transform_standings()

    seasons_dir = RAW / "seasons"
    if seasons_dir.exists():
        for season_dir in sorted(seasons_dir.iterdir()):
            if season_dir.is_dir():
                sid = season_dir.name
                print(f"\nSaison {sid} ...")
                transform_events(sid)
                transform_player_stats(sid)

    print(f"\n{'=' * 60}")
    print(f"Fertig! Kuratierte Tabellen unter: {CURATED}")
    print("Naechster Schritt: Tabellen nach PostgreSQL laden (Serving Layer)")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
