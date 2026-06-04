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
    from pyspark.sql import Row
    from pyspark.sql.functions import col, explode, lit, when
    from pyspark.sql.types import (
        StructType, StructField,
        LongType, StringType, IntegerType, DoubleType
    )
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


def _int(v):
    try: return int(v) if v is not None else None
    except (TypeError, ValueError): return None

def _float(v):
    try: return float(v) if v is not None else None
    except (TypeError, ValueError): return None

def _long(v):
    try: return int(v) if v is not None else None
    except (TypeError, ValueError): return None

def _str(v):
    return str(v) if v is not None else None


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
    path = RAW / "meta" / "standings_current.json"
    raw = json.loads(path.read_text(encoding="utf-8"))
    entries = raw.get("standings", [])
    if entries and isinstance(entries[0], list):
        entries = entries[0]
    rows = [
        {
            "position":        _int(e.get("position")),
            "team_id":         _str(e.get("team_id")),
            "team_name":       _str(e.get("team")),
            "played":          _int(e.get("played")),
            "wins":            _int(e.get("won")),
            "draws":           _int(e.get("drawn")),
            "losses":          _int(e.get("lost")),
            "goals_for":       _int(e.get("gf")),
            "goals_against":   _int(e.get("ga")),
            "goal_difference": _int(e.get("gd")),
            "points":          _int(e.get("pts")),
            "xgf":             _float(e.get("xgf")),
            "xga":             _float(e.get("xga")),
            "xgd":             _float(e.get("xgd")),
            "form":            _str(e.get("form")),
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
    season_dir = RAW / "seasons" / season_id
    df = load_json(season_dir / "event_details_full.json")

    if len(df.columns) == 0 or "id" not in df.columns:
        print(f"  [SKIP] events season {season_id} \u2014 leer")
        return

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


PLAYER_STATS_SCHEMA = StructType([
    StructField("player_id",            LongType(),    True),
    StructField("player_name",           StringType(),  True),
    StructField("match_id",              LongType(),    True),
    StructField("team_id",               StringType(),  True),
    StructField("minutes_played",        IntegerType(), True),
    StructField("rating",                DoubleType(),  True),
    StructField("goals",                 IntegerType(), True),
    StructField("assists",               IntegerType(), True),
    StructField("xg",                    DoubleType(),  True),
    StructField("xa",                    DoubleType(),  True),
    StructField("shots",                 IntegerType(), True),
    StructField("shots_on_target",       IntegerType(), True),
    StructField("passes",                IntegerType(), True),
    StructField("accurate_passes",       IntegerType(), True),
    StructField("key_passes",            IntegerType(), True),
    StructField("crosses",               IntegerType(), True),
    StructField("long_balls",            IntegerType(), True),
    StructField("dribble_attempts",      IntegerType(), True),
    StructField("dribbles_succeeded",    IntegerType(), True),
    StructField("duels_total",           IntegerType(), True),
    StructField("duels_won",             IntegerType(), True),
    StructField("aerials_total",         IntegerType(), True),
    StructField("aerials_won",           IntegerType(), True),
    StructField("tackles",               IntegerType(), True),
    StructField("interceptions",         IntegerType(), True),
    StructField("clearances",            IntegerType(), True),
    StructField("recoveries",            IntegerType(), True),
    StructField("fouls_committed",       IntegerType(), True),
    StructField("fouls_suffered",        IntegerType(), True),
    StructField("yellow_cards",          IntegerType(), True),
    StructField("red_cards",             IntegerType(), True),
    StructField("touches",               IntegerType(), True),
    StructField("saves",                 IntegerType(), True),
])


def transform_player_stats(season_id: str):
    season_dir = RAW / "seasons" / season_id
    path = season_dir / "player_stats_by_player.json"
    if not path.exists():
        return
    raw = json.loads(path.read_text(encoding="utf-8"))

    rows = []
    for pid, stats in raw.items():
        for s in stats:
            player = s.get("player") or {}
            event  = s.get("event")  or {}
            team   = s.get("team")   or {}
            rows.append(Row(
                player_id          = _long(player.get("id")),
                player_name        = _str(player.get("name")),
                match_id           = _long(event.get("id")),
                team_id            = _str(team.get("id")),
                minutes_played     = _int(s.get("minutes_played")),
                rating             = _float(s.get("rating")),
                goals              = _int(s.get("goals")),
                assists            = _int(s.get("assists")),
                xg                 = _float(s.get("expected_goals")),
                xa                 = _float(s.get("expected_assists")),
                shots              = _int(s.get("shots")),
                shots_on_target    = _int(s.get("shots_on_target")),
                passes             = _int(s.get("passes")),
                accurate_passes    = _int(s.get("accurate_passes")),
                key_passes         = _int(s.get("key_passes")),
                crosses            = _int(s.get("crosses")),
                long_balls         = _int(s.get("long_balls")),
                dribble_attempts   = _int(s.get("dribble_attempts")),
                dribbles_succeeded = _int(s.get("dribbles_succeeded")),
                duels_total        = _int(s.get("duels_total")),
                duels_won          = _int(s.get("duels_won")),
                aerials_total      = _int(s.get("aerials_total")),
                aerials_won        = _int(s.get("aerials_won")),
                tackles            = _int(s.get("tackles")),
                interceptions      = _int(s.get("interceptions")),
                clearances         = _int(s.get("clearances")),
                recoveries         = _int(s.get("recoveries")),
                fouls_committed    = _int(s.get("fouls_committed")),
                fouls_suffered     = _int(s.get("fouls_suffered")),
                yellow_cards       = _int(s.get("yellow_cards")),
                red_cards          = _int(s.get("red_cards")),
                touches            = _int(s.get("touches")),
                saves              = _int(s.get("saves")),
            ))

    if not rows:
        print(f"  [SKIP] player_stats season {season_id} — leer")
        return

    df = spark.createDataFrame(rows, schema=PLAYER_STATS_SCHEMA)
    df.write.mode("overwrite").parquet(str(CURATED / "player_match_stats" / season_id))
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
