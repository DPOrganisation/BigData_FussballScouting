#!/usr/bin/env python3
"""
Similarity Score Analytics
==========================
Berechnet Spielstil-Aehnlichkeit zwischen Spielern basierend auf per-90-Metriken.

Pipeline:
  1. Laedt per-90 Feature-Vektoren aus `player_season_stats`
  2. Normalisiert via StandardScaler (Z-Score) je Feature
  3. Berechnet Cosine Similarity fuer alle Spielerpaare
  4. Schreibt Top-N aehnlichste Spieler je Spieler in `player_similarity`

Optionen (Umgebungsvariablen):
  TOP_N        - Anzahl aehnlichster Spieler je Spieler (default: 10)
  MIN_MINUTES  - Mindestminuten fuer Aufnahme in Berechnung (default: 270)
  SEASON_ID    - Saison (default: aktuellste in player_season_stats)

Start:
    python3 analytics/similarity_score.py

Abhaengigkeiten:
    pip install psycopg2-binary python-dotenv numpy scikit-learn
"""

import os
import json
import time
import math
import numpy as np
from dotenv import load_dotenv

load_dotenv()

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    raise SystemExit("pip install psycopg2-binary")

try:
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics.pairwise import cosine_similarity
except ImportError:
    raise SystemExit("pip install scikit-learn")

# ------------------------------------------------------------------ Config
PG_HOST     = os.getenv("POSTGRES_HOST",    "localhost")
PG_PORT     = int(os.getenv("POSTGRES_PORT", 5432))
PG_DB       = os.getenv("POSTGRES_DB",      "scouting")
PG_USER     = os.getenv("POSTGRES_USER",    "scouting")
PG_PASS     = os.getenv("POSTGRES_PASSWORD","scouting")
TOP_N       = int(os.getenv("TOP_N",        10))
MIN_MINUTES = int(os.getenv("MIN_MINUTES",  270))
SEASON_ID   = os.getenv("SEASON_ID", None)

# Feature-Vektoren fuer Spielstil-Aehnlichkeit
# Absichtlich KEINE reinen Output-Metriken (goals) als Haupttreiber,
# sondern Verhaltens- und Raummetriken die den Spielstil beschreiben.
FEATURES = [
    "goals_per90",
    "assists_per90",
    "xg_per90",
    "xa_per90",
    "shots_per90",
    "key_passes_per90",
    "crosses_per90",
    "dribbles_per90",
    "tackles_per90",
    "interceptions_per90",
    "clearances_per90",
    "pass_acc_pct",
    "duels_won_pct",
    "aerials_won_pct",
]


# ------------------------------------------------------------------ Schema
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS player_similarity (
    player_id         BIGINT,
    season_id         BIGINT,
    similar_player_id BIGINT,
    similarity_score  DOUBLE PRECISION,   -- 0.0 bis 1.0 (Cosine)
    player_name       TEXT,
    similar_name      TEXT,
    player_pos_group  TEXT,
    similar_pos_group TEXT,
    rank              INTEGER,            -- 1 = aehnlichster
    computed_at       TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (player_id, season_id, similar_player_id)
);

CREATE INDEX IF NOT EXISTS idx_psim_player  ON player_similarity (player_id, season_id);
CREATE INDEX IF NOT EXISTS idx_psim_similar ON player_similarity (similar_player_id, season_id);
CREATE INDEX IF NOT EXISTS idx_psim_score   ON player_similarity (similarity_score DESC);
"""


def get_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS, options="-c client_encoding=UTF8"
    )


def init_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)
    conn.commit()
    print("  [OK] Schema player_similarity bereit")


# ------------------------------------------------------------------ Daten laden
def load_players(conn, season_id: int) -> list[dict]:
    with conn.cursor() as cur:
        feature_cols = ", ".join(FEATURES)
        cur.execute(f"""
            SELECT
                player_id, player_name, position, total_minutes, season_id,
                {feature_cols}
            FROM player_season_stats
            WHERE season_id = %s
              AND total_minutes >= %s
        """, (season_id, MIN_MINUTES))
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def load_pos_groups(conn, season_id: int) -> dict:
    """Gibt {player_id: pos_group} zurueck aus player_scores."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT player_id, pos_group FROM player_scores WHERE season_id = %s",
            (season_id,)
        )
        return {row[0]: row[1] for row in cur.fetchall()}


def get_latest_season(conn) -> int | None:
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(season_id) FROM player_season_stats")
        row = cur.fetchone()
        return row[0] if row else None


# ------------------------------------------------------------------ Feature-Matrix
def build_matrix(players: list[dict]) -> np.ndarray:
    matrix = []
    for p in players:
        vec = []
        for f in FEATURES:
            val = p.get(f)
            if val is None or (isinstance(val, float) and math.isnan(val)):
                vec.append(0.0)
            else:
                vec.append(float(val))
        matrix.append(vec)
    return np.array(matrix, dtype=np.float64)


# ------------------------------------------------------------------ Hauptberechnung
def calculate_similarity(conn, season_id: int):
    print(f"  Lade Spieler fuer Saison {season_id} (min. {MIN_MINUTES} min) ...")
    players = load_players(conn, season_id)
    if len(players) < 2:
        print("  [WARN] Zu wenige Spieler fuer Similarity-Berechnung")
        return

    print(f"  {len(players)} Spieler geladen")
    pos_map = load_pos_groups(conn, season_id)

    # Feature-Matrix normalisieren
    matrix = build_matrix(players)
    scaler = StandardScaler()
    matrix_scaled = scaler.fit_transform(matrix)

    # Cosine Similarity (n x n Matrix)
    sim_matrix = cosine_similarity(matrix_scaled)

    # --- Alte Eintraege fuer diese Saison loeschen ---
    with conn.cursor() as cur:
        cur.execute("DELETE FROM player_similarity WHERE season_id = %s", (season_id,))
    conn.commit()

    # Top-N je Spieler sammeln
    records = []
    n = len(players)
    for i in range(n):
        sims = [
            (sim_matrix[i][j], j)
            for j in range(n)
            if j != i
        ]
        sims.sort(key=lambda x: x[0], reverse=True)
        top = sims[:TOP_N]

        pi = players[i]
        for rank, (score, j) in enumerate(top, start=1):
            pj = players[j]
            records.append((
                pi["player_id"],
                season_id,
                pj["player_id"],
                round(float(score), 4),
                pi["player_name"],
                pj["player_name"],
                pos_map.get(pi["player_id"], "?"),
                pos_map.get(pj["player_id"], "?"),
                rank,
            ))

    sql = """
        INSERT INTO player_similarity
            (player_id, season_id, similar_player_id, similarity_score,
             player_name, similar_name, player_pos_group, similar_pos_group, rank)
        VALUES %s
        ON CONFLICT (player_id, season_id, similar_player_id) DO UPDATE SET
            similarity_score  = EXCLUDED.similarity_score,
            player_name       = EXCLUDED.player_name,
            similar_name      = EXCLUDED.similar_name,
            player_pos_group  = EXCLUDED.player_pos_group,
            similar_pos_group = EXCLUDED.similar_pos_group,
            rank              = EXCLUDED.rank,
            computed_at       = NOW()
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, records)
    conn.commit()
    print(f"  [OK] {len(records):,} Similarity-Eintraege gespeichert (Top-{TOP_N} je Spieler)")


# ------------------------------------------------------------------ Validierung
def show_examples(conn, season_id: int, n: int = 5):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT player_name, similar_name, player_pos_group,
                   similar_pos_group, ROUND(similarity_score::numeric, 3) AS sim,
                   rank
            FROM player_similarity
            WHERE season_id = %s AND rank = 1
            ORDER BY similarity_score DESC
            LIMIT %s
        """, (season_id, n))
        rows = cur.fetchall()

    if not rows:
        print("  [WARN] Keine Eintraege gefunden")
        return

    print(f"\n  Top-{n} aehnlichste Spielerpaare (Saison {season_id}):")
    for name, sim_name, pg, sim_pg, score, _ in rows:
        print(f"    {score:.3f}  {name:<25} <-> {sim_name:<25} ({pg} / {sim_pg})")


# ------------------------------------------------------------------ Main
def main():
    print("=" * 60)
    print("Similarity Score Analytics")
    print("=" * 60)

    print("\nVerbinde mit PostgreSQL ...")
    for attempt in range(1, 7):
        try:
            conn = get_conn()
            print(f"  [OK] Verbunden (Versuch {attempt})")
            break
        except psycopg2.OperationalError:
            print(f"  [WAIT] ({attempt}/6)")
            time.sleep(5)
    else:
        raise SystemExit("PostgreSQL nicht erreichbar.")

    init_schema(conn)

    season_id = int(SEASON_ID) if SEASON_ID else get_latest_season(conn)
    if season_id is None:
        raise SystemExit("Keine Saison gefunden. Bitte zuerst scouting_score.py ausfuehren.")
    print(f"  Saison: {season_id}")

    print("\nBerechne Similarity Scores ...")
    calculate_similarity(conn, season_id)

    show_examples(conn, season_id)

    conn.close()
    print(f"\n{'=' * 60}")
    print("Fertig! Naechster Schritt: python3 api/similarity.py")
    print("=" * 60)


if __name__ == "__main__":
    main()
