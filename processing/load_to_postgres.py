#!/usr/bin/env python3
"""
Serving Layer: Parquet → PostgreSQL

Liest alle kuratierten Parquet-Tabellen aus data/curated/
und laedt sie in PostgreSQL (Upsert-Logik).

Voraussetzungen:
    pip install pandas pyarrow psycopg2-binary python-dotenv

Start:
    python3 processing/load_to_postgres.py

Umgebungsvariablen (.env oder Shell):
    POSTGRES_HOST      (default: localhost)
    POSTGRES_PORT      (default: 5432)
    POSTGRES_DB        (default: scouting)
    POSTGRES_USER      (default: scouting)
    POSTGRES_PASSWORD  (default: scouting)
"""

import os
import math
import time
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

try:
    import numpy as np
    import pandas as pd
    import pyarrow.parquet as pq
except ImportError:
    raise SystemExit("Fehlende Abhaengigkeiten.\nInstalliere: pip install pandas pyarrow numpy")

try:
    import psycopg2
    from psycopg2.extras import execute_values
    from psycopg2.extensions import register_adapter, AsIs
except ImportError:
    raise SystemExit("Fehlende Abhaengigkeit.\nInstalliere: pip install psycopg2-binary")

# psycopg2 kann numpy-Skalare (z. B. numpy.int64 aus Parquet/pandas) nicht
# direkt serialisieren -> auf native Python-Typen abbilden.
def _adapt_numpy(value):
    return AsIs(value.item())

for _np_type in (np.int8, np.int16, np.int32, np.int64,
                 np.uint8, np.uint16, np.uint32, np.uint64,
                 np.float16, np.float32, np.float64, np.bool_):
    register_adapter(_np_type, _adapt_numpy)

# ------------------------------------------------------------------ Konfiguration
CURATED = Path("data/curated")

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", 5432))
PG_DB   = os.getenv("POSTGRES_DB",   "scouting")
PG_USER = os.getenv("POSTGRES_USER",  "scouting")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "scouting")

BATCH_SIZE = 2000

# INTEGER-Spalten in player_match_stats die gecasted werden muessen
# Pandas liest sie als float64 (wegen NaN), psycopg2 schickt sie dann
# als Python-float was Postgres als out-of-range ablehnt.
PMS_INT_COLS = [
    "minutes_played", "goals", "assists", "shots", "shots_on_target",
    "passes", "accurate_passes", "key_passes", "crosses", "long_balls",
    "dribble_attempts", "dribbles_succeeded", "duels_total", "duels_won",
    "aerials_total", "aerials_won", "tackles", "interceptions", "clearances",
    "recoveries", "fouls_committed", "fouls_suffered", "yellow_cards",
    "red_cards", "touches", "saves",
]


# ------------------------------------------------------------------ Verbindung
def get_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS, options="-c client_encoding=UTF8"
    )


# ------------------------------------------------------------------ Schema
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS players (
    player_id           BIGINT PRIMARY KEY,
    name                TEXT,
    position            TEXT,
    specific_position   TEXT,
    jersey_number       TEXT,
    date_of_birth       TEXT,
    nationality         TEXT,
    height              TEXT,
    weight              TEXT,
    preferred_foot      TEXT,
    market_value        TEXT,
    contract_until      TEXT,
    availability        TEXT,
    injury_type         TEXT,
    injury_expected_return TEXT,
    team_id             TEXT,
    team_name           TEXT
);

CREATE TABLE IF NOT EXISTS teams (
    team_id     BIGINT PRIMARY KEY,
    name        TEXT,
    short_name  TEXT,
    country     TEXT
);

CREATE TABLE IF NOT EXISTS standings (
    team_id         TEXT PRIMARY KEY,
    position        INTEGER,
    team_name       TEXT,
    played          INTEGER,
    wins            INTEGER,
    draws           INTEGER,
    losses          INTEGER,
    goals_for       INTEGER,
    goals_against   INTEGER,
    goal_difference INTEGER,
    points          INTEGER,
    xgf             DOUBLE PRECISION,
    xga             DOUBLE PRECISION,
    xgd             DOUBLE PRECISION,
    form            TEXT
);

CREATE TABLE IF NOT EXISTS matches (
    match_id        BIGINT PRIMARY KEY,
    season_id       BIGINT,
    home_team_id    TEXT,
    home_team_name  TEXT,
    away_team_id    TEXT,
    away_team_name  TEXT,
    status          TEXT,
    event_date      TEXT,
    round_number    TEXT,
    round_name      TEXT,
    home_goals      INTEGER,
    away_goals      INTEGER
);

CREATE TABLE IF NOT EXISTS player_match_stats (
    player_id           BIGINT,
    match_id            BIGINT,
    player_name         TEXT,
    team_id             TEXT,
    minutes_played      INTEGER,
    rating              DOUBLE PRECISION,
    goals               INTEGER,
    assists             INTEGER,
    xg                  DOUBLE PRECISION,
    xa                  DOUBLE PRECISION,
    shots               INTEGER,
    shots_on_target     INTEGER,
    passes              INTEGER,
    accurate_passes     INTEGER,
    key_passes          INTEGER,
    crosses             INTEGER,
    long_balls          INTEGER,
    dribble_attempts    INTEGER,
    dribbles_succeeded  INTEGER,
    duels_total         INTEGER,
    duels_won           INTEGER,
    aerials_total       INTEGER,
    aerials_won         INTEGER,
    tackles             INTEGER,
    interceptions       INTEGER,
    clearances          INTEGER,
    recoveries          INTEGER,
    fouls_committed     INTEGER,
    fouls_suffered      INTEGER,
    yellow_cards        INTEGER,
    red_cards           INTEGER,
    touches             INTEGER,
    saves               INTEGER,
    PRIMARY KEY (player_id, match_id)
);

-- Indizes fuer Join- und Filter-Performance
CREATE INDEX IF NOT EXISTS idx_matches_season        ON matches (season_id);
CREATE INDEX IF NOT EXISTS idx_matches_home_team     ON matches (home_team_id);
CREATE INDEX IF NOT EXISTS idx_matches_away_team     ON matches (away_team_id);
CREATE INDEX IF NOT EXISTS idx_pms_player            ON player_match_stats (player_id);
CREATE INDEX IF NOT EXISTS idx_pms_match             ON player_match_stats (match_id);
CREATE INDEX IF NOT EXISTS idx_pms_team              ON player_match_stats (team_id);
CREATE INDEX IF NOT EXISTS idx_players_team          ON players (team_id);
CREATE INDEX IF NOT EXISTS idx_players_position      ON players (position);
"""


def init_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)
    conn.commit()
    print("  [OK] Schema initialisiert")


# ------------------------------------------------------------------ Parquet lesen
def read_parquet_dir(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    parts = list(path.rglob("*.parquet"))
    if not parts:
        return pd.DataFrame()
    return pq.read_table(path).to_pandas()


def read_partitioned_parquet(base: Path) -> pd.DataFrame:
    frames = []
    if not base.exists():
        return pd.DataFrame()
    for season_dir in sorted(base.iterdir()):
        if season_dir.is_dir():
            df = read_parquet_dir(season_dir)
            if not df.empty:
                frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# ------------------------------------------------------------------ Typ-Konvertierung
def py_val(v):
    """
    Konvertiert jeden Wert zu einem Python-nativen Typ den psycopg2 versteht.
    numpy.int64, numpy.float64, pandas NA, NaN, float(inf) -> int / float / None
    """
    # None und pandas NA
    if v is None or v is pd.NA:
        return None
    # numpy Integer-Typen
    if isinstance(v, (np.integer,)):
        return int(v)
    # numpy Float-Typen
    if isinstance(v, (np.floating,)):
        return None if math.isnan(v) else float(v)
    # Python float NaN
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


# ------------------------------------------------------------------ Typ-Cast Helper
def cast_int_cols(df: pd.DataFrame, cols: list) -> pd.DataFrame:
    """
    Castet float64-Spalten (entstanden durch NaN in int-Feldern) zurueck
    auf pandas Int64 (nullable integer). psycopg2 schickt dann Python int
    oder None statt float an Postgres.
    """
    for col in cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    return df


# ------------------------------------------------------------------ Upsert-Helper
def upsert(conn, table: str, df: pd.DataFrame, conflict_cols: list, update_cols: list):
    if df.empty:
        print(f"  [SKIP] {table} — keine Daten")
        return

    # NaN/NA → None fuer psycopg2
    # pandas Int64 NA wird automatisch zu None beim itertuples()
    df = df.where(pd.notna(df), other=None)

    cols     = list(df.columns)
    conflict = ", ".join(conflict_cols)
    updates  = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    sql      = (
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
        f"ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
    )

    # itertuples gibt pandas NA als <NA> zurueck — zu None konvertieren
    def to_row(t):
        return tuple(None if (v is pd.NA or (isinstance(v, float) and v != v)) else v
                     for v in t)

    total  = len(df)
    loaded = 0
    with conn.cursor() as cur:
        rows = [to_row(r) for r in df.itertuples(index=False, name=None)]
        for i in range(0, total, BATCH_SIZE):
            execute_values(cur, sql, rows[i:i + BATCH_SIZE])
            loaded += min(BATCH_SIZE, total - i)
    conn.commit()
    print(f"  [OK] {table}: {loaded:,} Zeilen geladen")


# ------------------------------------------------------------------ Loader
def load_players(conn):
    df = read_parquet_dir(CURATED / "players")
    if df.empty:
        print("  [SKIP] players — keine Daten"); return
    upsert(conn, "players", df, ["player_id"], [c for c in df.columns if c != "player_id"])


def load_teams(conn):
    df = read_parquet_dir(CURATED / "teams")
    if df.empty:
        print("  [SKIP] teams — keine Daten"); return
    upsert(conn, "teams", df, ["team_id"], [c for c in df.columns if c != "team_id"])


def load_standings(conn):
    df = read_parquet_dir(CURATED / "standings")
    if df.empty:
        print("  [SKIP] standings — keine Daten"); return
    upsert(conn, "standings", df, ["team_id"], [c for c in df.columns if c != "team_id"])


def load_matches(conn):
    df = read_partitioned_parquet(CURATED / "matches")
    if df.empty:
        print("  [SKIP] matches — keine Daten"); return
    df = df.drop_duplicates(subset=["match_id"])
    upsert(conn, "matches", df, ["match_id"], [c for c in df.columns if c != "match_id"])


def load_player_match_stats(conn):
    df = read_partitioned_parquet(CURATED / "player_match_stats")
    if df.empty:
        print("  [SKIP] player_match_stats — keine Daten"); return
    df = df.drop_duplicates(subset=["player_id", "match_id"])
    # Fix: float64 → Int64 (nullable) damit psycopg2 int/None statt float sendet
    df = cast_int_cols(df, PMS_INT_COLS)
    update_cols = [c for c in df.columns if c not in ("player_id", "match_id")]
    upsert(conn, "player_match_stats", df, ["player_id", "match_id"], update_cols)


# ------------------------------------------------------------------ Main
def main():
    print("=" * 60)
    print("Serving Layer: Parquet → PostgreSQL")
    print(f"Ziel: {PG_USER}@{PG_HOST}:{PG_PORT}/{PG_DB}")
    print("=" * 60)

    print("\nVerbinde mit PostgreSQL ...")
    for attempt in range(1, 7):
        try:
            conn = get_conn()
            print(f"  [OK] Verbunden (Versuch {attempt})")
            break
        except psycopg2.OperationalError:
            print(f"  [WAIT] Postgres nicht bereit, warte 5s ... ({attempt}/6)")
            time.sleep(5)
    else:
        raise SystemExit("PostgreSQL nicht erreichbar. Ist der Container gestartet?")

    print("\nInitialisiere Schema ...")
    init_schema(conn)

    print("\nLade Stammdaten ...")
    load_players(conn)
    load_teams(conn)
    load_standings(conn)

    print("\nLade Match-Daten ...")
    load_matches(conn)

    print("\nLade Player-Match-Stats ...")
    load_player_match_stats(conn)

    conn.close()

    print(f"\n{'=' * 60}")
    print("Fertig! Daten sind in PostgreSQL verfuegbar.")
    print("=" * 60)


if __name__ == "__main__":
    main()
