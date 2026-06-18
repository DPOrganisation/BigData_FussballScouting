#!/usr/bin/env python3
"""
Scouting Score Analytics
========================
Berechnet positionsspezifische Scouting Scores (0-100) pro Spieler & Saison.

Pipeline:
  1. Erstellt/refresht Materialized View `player_season_stats`
  2. Berechnet Percentile Ranks je Positionsgruppe (gegen Peers mit genuegend Minuten)
  3. Berechnet gewichteten Scouting Score 0-100
  4. Schreibt Ergebnis in Tabelle `player_scores`

Mindestminuten je Positionsgruppe (MIN_MINUTES_BY_POS):
  GK       : 900  (ca. 10 volle Spiele - Small-Sample-Schutz)
  Alle anderen: 270  (3 volle Spiele)

Start:
    python3 analytics/scouting_score.py
"""

import os
import math
import time
from dotenv import load_dotenv

load_dotenv()

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    raise SystemExit("pip install psycopg2-binary")

# ------------------------------------------------------------------ Config
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", 5432))
PG_DB   = os.getenv("POSTGRES_DB",   "scouting")
PG_USER = os.getenv("POSTGRES_USER",  "scouting")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "scouting")

# Positionsspezifische Mindestminuten
MIN_MINUTES_BY_POS = {
    "GK":       900,   # ~10 Spiele - verhindert Small-Sample-Ausreisser
    "DEF_CEN":  270,
    "DEF_WIDE": 270,
    "MID_DEF":  270,
    "MID_CEN":  270,
    "MID_OFF":  270,
    "FWD":      270,
}
MIN_MINUTES_DEFAULT = 270

# ------------------------------------------------------------------ Positionsgruppen
POS_MAP = {
    "F": "FWD", "CF": "FWD", "ST": "FWD", "LW": "FWD", "RW": "FWD",
    "AM": "MID_OFF", "SS": "MID_OFF", "CAM": "MID_OFF",
    "M": "MID_CEN", "CM": "MID_CEN", "LM": "MID_CEN", "RM": "MID_CEN",
    "DM": "MID_DEF", "CDM": "MID_DEF",
    "LB": "DEF_WIDE", "RB": "DEF_WIDE", "LWB": "DEF_WIDE", "RWB": "DEF_WIDE",
    "D": "DEF_CEN", "CB": "DEF_CEN", "SW": "DEF_CEN",
    "G": "GK", "GK": "GK",
}

# ------------------------------------------------------------------ Gewichte
WEIGHTS = {
    "FWD": {
        "goals_per90":      (0.25, 0.30),
        "assists_per90":    (0.08, 0.10),
        "xg_per90":         (0.20, 0.00),
        "xa_per90":         (0.07, 0.00),
        "shots_per90":      (0.08, 0.25),
        "key_passes_per90": (0.05, 0.12),
        "dribbles_per90":   (0.07, 0.08),
        "duels_won_pct":    (0.10, 0.10),
        "pass_acc_pct":     (0.05, 0.05),
        "avg_rating":       (0.05, 0.00),
    },
    "MID_OFF": {
        "goals_per90":      (0.12, 0.15),
        "assists_per90":    (0.12, 0.15),
        "xg_per90":         (0.12, 0.00),
        "xa_per90":         (0.13, 0.00),
        "key_passes_per90": (0.10, 0.22),
        "shots_per90":      (0.05, 0.10),
        "dribbles_per90":   (0.08, 0.09),
        "pass_acc_pct":     (0.13, 0.14),
        "duels_won_pct":    (0.10, 0.10),
        "avg_rating":       (0.05, 0.05),
    },
    "MID_CEN": {
        "goals_per90":      (0.06, 0.08),
        "assists_per90":    (0.08, 0.10),
        "xg_per90":         (0.08, 0.00),
        "xa_per90":         (0.08, 0.00),
        "key_passes_per90": (0.10, 0.18),
        "pass_acc_pct":     (0.18, 0.22),
        "dribbles_per90":   (0.07, 0.08),
        "tackles_per90":    (0.08, 0.10),
        "duels_won_pct":    (0.12, 0.14),
        "avg_rating":       (0.05, 0.10),
    },
    "MID_DEF": {
        "goals_per90":          (0.03, 0.04),
        "assists_per90":        (0.05, 0.06),
        "xg_per90":             (0.05, 0.00),
        "xa_per90":             (0.05, 0.00),
        "key_passes_per90":     (0.07, 0.12),
        "pass_acc_pct":         (0.18, 0.23),
        "tackles_per90":        (0.15, 0.18),
        "interceptions_per90":  (0.15, 0.18),
        "duels_won_pct":        (0.12, 0.14),
        "avg_rating":           (0.05, 0.05),
    },
    "DEF_WIDE": {
        "assists_per90":        (0.08, 0.10),
        "xa_per90":             (0.08, 0.00),
        "key_passes_per90":     (0.07, 0.13),
        "crosses_per90":        (0.10, 0.13),
        "pass_acc_pct":         (0.15, 0.18),
        "tackles_per90":        (0.15, 0.18),
        "interceptions_per90":  (0.12, 0.14),
        "duels_won_pct":        (0.12, 0.14),
        "aerials_won_pct":      (0.08, 0.10),
        "avg_rating":           (0.05, 0.00),
    },
    "DEF_CEN": {
        "tackles_per90":        (0.18, 0.20),
        "interceptions_per90":  (0.18, 0.20),
        "clearances_per90":     (0.12, 0.14),
        "aerials_won_pct":      (0.18, 0.20),
        "duels_won_pct":        (0.12, 0.14),
        "pass_acc_pct":         (0.12, 0.12),
        "xa_per90":             (0.05, 0.00),
        "avg_rating":           (0.05, 0.00),
    },
    "GK": {
        "saves_per90":  (0.55, 0.65),
        "avg_rating":   (0.45, 0.35),
    },
}

# ------------------------------------------------------------------ Verbindung
def get_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS, options="-c client_encoding=UTF8"
    )


# ------------------------------------------------------------------ Schema
SCHEMA_SQL = """
CREATE OR REPLACE FUNCTION safe_div(numerator DOUBLE PRECISION, denominator DOUBLE PRECISION)
RETURNS DOUBLE PRECISION LANGUAGE sql IMMUTABLE AS
$$
  SELECT CASE WHEN denominator IS NULL OR denominator = 0 THEN NULL
              ELSE numerator / denominator END;
$$;

DROP MATERIALIZED VIEW IF EXISTS player_season_stats CASCADE;
CREATE MATERIALIZED VIEW player_season_stats AS
WITH base AS (
  SELECT
    s.player_id,
    p.name                                          AS player_name,
    p.position,
    p.specific_position,
    p.team_id,
    p.team_name,
    p.date_of_birth,
    p.market_value,
    m.season_id,
    COUNT(*)                                        AS matches_played,
    SUM(s.minutes_played)                           AS total_minutes,
    SUM(s.goals)                                    AS goals,
    SUM(s.assists)                                  AS assists,
    SUM(s.shots)                                    AS shots,
    SUM(s.shots_on_target)                          AS shots_on_target,
    SUM(s.key_passes)                               AS key_passes,
    SUM(s.crosses)                                  AS crosses,
    SUM(s.passes)                                   AS passes,
    SUM(s.accurate_passes)                          AS accurate_passes,
    SUM(s.dribbles_succeeded)                       AS dribbles_succeeded,
    SUM(s.dribble_attempts)                         AS dribble_attempts,
    SUM(s.duels_won)                                AS duels_won,
    SUM(s.duels_total)                              AS duels_total,
    SUM(s.aerials_won)                              AS aerials_won,
    SUM(s.aerials_total)                            AS aerials_total,
    SUM(s.tackles)                                  AS tackles,
    SUM(s.interceptions)                            AS interceptions,
    SUM(s.clearances)                               AS clearances,
    SUM(s.saves)                                    AS saves,
    COUNT(s.xg)                                     AS xg_matches,
    SUM(s.xg)                                       AS xg_total,
    SUM(s.xa)                                       AS xa_total,
    AVG(s.rating)                                   AS avg_rating
  FROM player_match_stats s
  JOIN players p USING (player_id)
  JOIN matches m  USING (match_id)
  WHERE s.minutes_played > 0
  GROUP BY s.player_id, p.name, p.position, p.specific_position,
           p.team_id, p.team_name, p.date_of_birth, p.market_value, m.season_id
)
SELECT
  *,
  CASE WHEN matches_played > 0
       AND xg_matches::float / matches_played >= 0.4
       THEN true ELSE false END                     AS has_xg,
  safe_div(goals * 90.0,              total_minutes) AS goals_per90,
  safe_div(assists * 90.0,            total_minutes) AS assists_per90,
  safe_div(xg_total * 90.0,           total_minutes) AS xg_per90,
  safe_div(xa_total * 90.0,           total_minutes) AS xa_per90,
  safe_div(shots * 90.0,              total_minutes) AS shots_per90,
  safe_div(key_passes * 90.0,         total_minutes) AS key_passes_per90,
  safe_div(crosses * 90.0,            total_minutes) AS crosses_per90,
  safe_div(dribbles_succeeded * 90.0, total_minutes) AS dribbles_per90,
  safe_div(tackles * 90.0,            total_minutes) AS tackles_per90,
  safe_div(interceptions * 90.0,      total_minutes) AS interceptions_per90,
  safe_div(clearances * 90.0,         total_minutes) AS clearances_per90,
  safe_div(saves * 90.0,              total_minutes) AS saves_per90,
  safe_div(accurate_passes * 100.0,   passes)        AS pass_acc_pct,
  safe_div(duels_won * 100.0,         duels_total)   AS duels_won_pct,
  safe_div(aerials_won * 100.0,       aerials_total) AS aerials_won_pct,
  safe_div(shots_on_target * 100.0,   shots)         AS shots_on_target_pct
FROM base;

CREATE INDEX IF NOT EXISTS idx_pss_player ON player_season_stats (player_id);
CREATE INDEX IF NOT EXISTS idx_pss_season ON player_season_stats (season_id);
CREATE INDEX IF NOT EXISTS idx_pss_pos    ON player_season_stats (position);

CREATE TABLE IF NOT EXISTS player_scores (
    player_id      BIGINT,
    season_id      BIGINT,
    player_name    TEXT,
    team_name      TEXT,
    position       TEXT,
    pos_group      TEXT,
    total_minutes  INTEGER,
    matches_played INTEGER,
    has_xg         BOOLEAN,
    scouting_score DOUBLE PRECISION,
    score_details  JSONB,
    computed_at    TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (player_id, season_id)
);

CREATE INDEX IF NOT EXISTS idx_ps_score  ON player_scores (scouting_score DESC);
CREATE INDEX IF NOT EXISTS idx_ps_pos    ON player_scores (pos_group);
CREATE INDEX IF NOT EXISTS idx_ps_season ON player_scores (season_id);
"""


def init_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)
    conn.commit()
    print("  [OK] Schema + Materialized View erstellt")


# ------------------------------------------------------------------ Hilfsfunktionen
def map_position(pos: str) -> str:
    if not pos:
        return "MID_CEN"
    return POS_MAP.get(pos.strip().upper(), "MID_CEN")


def percentile_rank(value, all_values):
    valid = [v for v in all_values if v is not None and not (isinstance(v, float) and math.isnan(v))]
    if not valid or value is None:
        return 50.0
    below = sum(1 for v in valid if v < value)
    return (below / len(valid)) * 100


def compute_score(row: dict, pos_group: str, peer_percentiles: dict) -> tuple:
    weights = WEIGHTS.get(pos_group, WEIGHTS["MID_CEN"])
    has_xg  = row.get("has_xg", False)
    w_idx   = 0 if has_xg else 1

    active_weights = {}
    for metric, w_tuple in weights.items():
        w = w_tuple[w_idx]
        if w > 0 and peer_percentiles.get(metric) is not None:
            active_weights[metric] = w

    total_weight = sum(active_weights.values())
    if total_weight == 0:
        return 50.0, {}

    score   = 0.0
    details = {}
    for metric, w in active_weights.items():
        pct     = peer_percentiles[metric]
        norm_w  = w / total_weight
        contrib = norm_w * pct
        score  += contrib
        details[metric] = {
            "percentile": round(pct, 1),
            "weight":     round(norm_w, 3),
            "contrib":    round(contrib, 2),
        }

    return round(score, 2), details


# ------------------------------------------------------------------ Hauptberechnung
def calculate_scores(conn):
    global_min = min(MIN_MINUTES_BY_POS.values())
    with conn.cursor() as cur:
        cur.execute("""
            SELECT player_id, season_id, player_name, team_name, position,
                   specific_position, total_minutes, matches_played, has_xg,
                   goals_per90, assists_per90, xg_per90, xa_per90,
                   shots_per90, key_passes_per90, crosses_per90, dribbles_per90,
                   tackles_per90, interceptions_per90, clearances_per90,
                   saves_per90,
                   pass_acc_pct, duels_won_pct, aerials_won_pct,
                   shots_on_target_pct, avg_rating
            FROM player_season_stats
            WHERE total_minutes >= %s
        """, (global_min,))
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]

    from collections import defaultdict
    import json

    # Positionsgruppe zuweisen + positionsspezifischen Threshold pruefen
    groups = defaultdict(list)
    skipped = 0
    for row in rows:
        pg = map_position(row["position"])
        row["pos_group"] = pg
        threshold = MIN_MINUTES_BY_POS.get(pg, MIN_MINUTES_DEFAULT)
        if row["total_minutes"] < threshold:
            skipped += 1
            continue
        groups[(row["season_id"], pg)].append(row)

    total_qualified = sum(len(v) for v in groups.values())
    print(f"  Qualifizierte Spieler: {total_qualified}  (gefiltert wegen pos. Threshold: {skipped})")
    for pg, min_m in sorted(MIN_MINUTES_BY_POS.items()):
        count = sum(len(v) for (_, g), v in groups.items() if g == pg)
        print(f"    {pg:<10} >= {min_m} min  -> {count} Spieler")

    # --- Alte Scores der betroffenen Saisons loeschen ---
    # Verhindert, dass Spieler die den Threshold nicht mehr erfuellen
    # (z.B. wegen erhoehtem GK-Minimum) als veraltete Eintraege stehen bleiben.
    affected_seasons = list({season_id for (season_id, _) in groups.keys()})
    if affected_seasons:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM player_scores WHERE season_id = ANY(%s)",
                (affected_seasons,)
            )
        deleted = cur.rowcount if hasattr(cur, 'rowcount') else '?'
        conn.commit()
        print(f"  Alte Scores geloescht fuer Saisons: {affected_seasons}")

    ALL_METRICS = [
        "goals_per90", "assists_per90", "xg_per90", "xa_per90",
        "shots_per90", "key_passes_per90", "crosses_per90", "dribbles_per90",
        "tackles_per90", "interceptions_per90", "clearances_per90", "saves_per90",
        "pass_acc_pct", "duels_won_pct", "aerials_won_pct",
        "shots_on_target_pct", "avg_rating",
    ]

    records = []
    for (season_id, pos_group), group_rows in groups.items():
        metric_vals = {m: [r.get(m) for r in group_rows] for m in ALL_METRICS}
        for row in group_rows:
            peer_pcts = {m: percentile_rank(row.get(m), metric_vals[m]) for m in ALL_METRICS}
            score, details = compute_score(row, pos_group, peer_pcts)
            records.append((
                row["player_id"], row["season_id"], row["player_name"],
                row["team_name"], row["position"], row["pos_group"],
                row["total_minutes"], row["matches_played"], row["has_xg"],
                score, json.dumps(details),
            ))

    sql = """
        INSERT INTO player_scores
            (player_id, season_id, player_name, team_name, position, pos_group,
             total_minutes, matches_played, has_xg, scouting_score, score_details)
        VALUES %s
        ON CONFLICT (player_id, season_id) DO UPDATE SET
            player_name    = EXCLUDED.player_name,
            team_name      = EXCLUDED.team_name,
            position       = EXCLUDED.position,
            pos_group      = EXCLUDED.pos_group,
            total_minutes  = EXCLUDED.total_minutes,
            matches_played = EXCLUDED.matches_played,
            has_xg         = EXCLUDED.has_xg,
            scouting_score = EXCLUDED.scouting_score,
            score_details  = EXCLUDED.score_details,
            computed_at    = NOW()
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, records)
    conn.commit()
    print(f"  [OK] {len(records):,} Scores berechnet und gespeichert")


# ------------------------------------------------------------------ Validierung
def show_top_scores(conn):
    with conn.cursor() as cur:
        cur.execute("""
            WITH latest AS (
                SELECT MAX(season_id) AS season_id FROM player_scores
            ),
            ranked AS (
                SELECT ps.*,
                       ROW_NUMBER() OVER (
                           PARTITION BY pos_group ORDER BY scouting_score DESC
                       ) AS rn
                FROM player_scores ps, latest l
                WHERE ps.season_id = l.season_id
            )
            SELECT pos_group, player_name, team_name, position,
                   matches_played, total_minutes,
                   ROUND(scouting_score::numeric, 1) AS score,
                   has_xg
            FROM ranked
            WHERE rn <= 5
            ORDER BY pos_group, score DESC;
        """)
        rows = cur.fetchall()

    if not rows:
        print("  [WARN] Keine Scores gefunden")
        return

    current_group = None
    for row in rows:
        pg, name, team, pos, mp, mins, score, has_xg = row
        if pg != current_group:
            current_group = pg
            print(f"\n  --- {pg} ---")
        xg_flag = "[xG]" if has_xg else "[no xG]"
        print(f"    {score:5.1f}  {name:<25} {team:<25} {pos:<6} {mp}G/{mins}min {xg_flag}")


# ------------------------------------------------------------------ Main
def main():
    print("=" * 60)
    print("Scouting Score Analytics")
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

    print("\nInitialisiere Schema + Materialized View ...")
    init_schema(conn)

    print("\nBerechne Scouting Scores ...")
    calculate_scores(conn)

    print("\nTop-5 Spieler je Positionsgruppe (aktuellste Saison):")
    show_top_scores(conn)

    conn.close()
    print(f"\n{'=' * 60}")
    print("Fertig! Naechster Schritt: python3 api/scores.py")
    print("=" * 60)


if __name__ == "__main__":
    main()
