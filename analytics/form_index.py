#!/usr/bin/env python3
"""
Form Index Analytics
====================
Berechnet einen Rolling Form Index fuer jeden Spieler basierend auf
den letzten N Spielen aus `player_match_stats`.

Formula (je Spiel):
  match_score = (
      rating_norm       * 0.30  +
      goal_contrib_norm * 0.25  +   # (goals + assists) per 90
      xg_xa_norm        * 0.20  +   # (xg + xa) per 90  (0 wenn nicht vorhanden)
      duels_norm        * 0.15  +   # duels_won_pct
      defensive_norm    * 0.10      # (tackles + interceptions) per 90
  ) * 100

Recency Weighting:
  Spielgewicht = DECAY ^ (position - 1)   (neuestes Spiel = position 0)
  DECAY = 0.85  (konfigurierbar via env FORM_DECAY)

Ergebnis je Spieler:
  form_5   = gewichteter Schnitt letzte 5 Spiele
  form_10  = gewichteter Schnitt letzte 10 Spiele
  trend    = form_5 - form_10  (positiv = in Form, negativ = Formtief)

Tabelle: player_form
  (player_id, season_id, form_5, form_10, trend,
   matches_used, last_match_date, computed_at)

Start:
    python3 analytics/form_index.py

Abhaengigkeiten:
    pip install psycopg2-binary python-dotenv
"""

import os
import json
import math
import time
from datetime import date
from dotenv import load_dotenv

load_dotenv()

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError:
    raise SystemExit("pip install psycopg2-binary")

# ------------------------------------------------------------------ Config
PG_HOST    = os.getenv("POSTGRES_HOST",    "localhost")
PG_PORT    = int(os.getenv("POSTGRES_PORT", 5432))
PG_DB      = os.getenv("POSTGRES_DB",      "scouting")
PG_USER    = os.getenv("POSTGRES_USER",    "scouting")
PG_PASS    = os.getenv("POSTGRES_PASSWORD","scouting")
FORM_DECAY = float(os.getenv("FORM_DECAY", 0.85))  # Recency-Decay (0.0-1.0)
SEASON_ID  = os.getenv("SEASON_ID", None)
MIN_MINUTES_PER_MATCH = int(os.getenv("MIN_MINUTES_PER_MATCH", 30))  # Kurzauftritte ignorieren

# Gewichte fuer match_score
W_RATING    = 0.30
W_CONTRIB   = 0.25  # goals + assists per 90
W_XG_XA     = 0.20  # xg + xa per 90
W_DUELS     = 0.15  # duels_won_pct
W_DEFENSIVE = 0.10  # (tackles + interceptions) per 90

# Normierungskonstanten (typische obere Grenze je Metrik, per 90)
NORM = {
    "rating":     10.0,   # SofaScore-Rating max
    "contrib":     2.0,   # (goals+assists) per 90 - sehr gut = 1.5+
    "xg_xa":       2.5,   # (xg+xa) per 90
    "duels_pct": 100.0,   # Prozent 0-100
    "defensive":   8.0,   # (tackles+interceptions) per 90
}


# ------------------------------------------------------------------ Schema
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS player_form (
    player_id      BIGINT,
    season_id      BIGINT,
    player_name    TEXT,
    team_name      TEXT,
    pos_group      TEXT,
    form_5         DOUBLE PRECISION,    -- Form letzte 5 Spiele (0-100)
    form_10        DOUBLE PRECISION,    -- Form letzte 10 Spiele (0-100)
    trend          DOUBLE PRECISION,    -- form_5 - form_10 (positiv = aufsteigend)
    matches_used   INTEGER,             -- tatsaechlich verwendete Spiele (<= 10)
    last_match_date DATE,
    computed_at    TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (player_id, season_id)
);

CREATE INDEX IF NOT EXISTS idx_pf_form5   ON player_form (form_5 DESC);
CREATE INDEX IF NOT EXISTS idx_pf_season  ON player_form (season_id);
CREATE INDEX IF NOT EXISTS idx_pf_pos     ON player_form (pos_group);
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
    print("  [OK] Schema player_form bereit")


def get_latest_season(conn) -> int | None:
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(season_id) FROM player_match_stats pms JOIN matches m USING (match_id)")
        row = cur.fetchone()
        return row[0] if row else None


# ------------------------------------------------------------------ Normierung
def _clamp(val: float, lo: float = 0.0, hi: float = 1.0) -> float:
    return max(lo, min(hi, val))


def safe(val, default: float = 0.0) -> float:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return default
    return float(val)


def score_match(row: dict) -> float:
    mins = safe(row.get("minutes_played"), 1.0)
    mult = mins / 90.0  # Skalierung fuer kurze Einsaetze

    rating_norm  = _clamp(safe(row.get("rating")) / NORM["rating"])

    goals   = safe(row.get("goals"))
    assists = safe(row.get("assists"))
    contrib = (goals + assists) * 90.0 / max(mins, 1.0)
    contrib_norm = _clamp(contrib / NORM["contrib"])

    xg = safe(row.get("xg"))
    xa = safe(row.get("xa"))
    has_xg = row.get("has_xg", False)
    if has_xg:
        xg_xa = (xg + xa) * 90.0 / max(mins, 1.0)
        xg_xa_norm = _clamp(xg_xa / NORM["xg_xa"])
    else:
        # Kein xG vorhanden: Gewicht auf contrib umschichten
        xg_xa_norm = contrib_norm

    duels_won   = safe(row.get("duels_won"))
    duels_total = safe(row.get("duels_total"), 1.0)
    duels_pct   = (duels_won / max(duels_total, 1.0)) * 100.0
    duels_norm  = _clamp(duels_pct / NORM["duels_pct"])

    tackles      = safe(row.get("tackles"))
    interceptions= safe(row.get("interceptions"))
    defensive    = (tackles + interceptions) * 90.0 / max(mins, 1.0)
    def_norm     = _clamp(defensive / NORM["defensive"])

    raw_score = (
        rating_norm  * W_RATING +
        contrib_norm * W_CONTRIB +
        xg_xa_norm   * W_XG_XA +
        duels_norm   * W_DUELS +
        def_norm     * W_DEFENSIVE
    )

    return round(raw_score * 100.0, 2)


# ------------------------------------------------------------------ Berechnung
def calculate_form(conn, season_id: int):
    # Letzte 10 Spiele je Spieler mit genuegend Minuten laden
    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                pms.player_id,
                p.name           AS player_name,
                p.team_name,
                m.event_date,
                pms.minutes_played,
                pms.goals,
                pms.assists,
                pms.rating,
                pms.xg,
                pms.xa,
                pms.duels_won,
                pms.duels_total,
                pms.tackles,
                pms.interceptions,
                CASE WHEN pms.xg IS NOT NULL THEN true ELSE false END AS has_xg
            FROM player_match_stats pms
            JOIN players  p USING (player_id)
            JOIN matches  m USING (match_id)
            WHERE m.season_id = %s
              AND pms.minutes_played >= %s
            ORDER BY pms.player_id, m.event_date DESC
        """, (season_id, MIN_MINUTES_PER_MATCH))
        cols = [d[0] for d in cur.description]
        all_rows = [dict(zip(cols, r)) for r in cur.fetchall()]

    # Pos-Group Mapping
    with conn.cursor() as cur:
        cur.execute(
            "SELECT player_id, pos_group FROM player_scores WHERE season_id = %s",
            (season_id,)
        )
        pos_map = {row[0]: row[1] for row in cur.fetchall()}

    # Gruppieren nach player_id (bereits sortiert nach match_date DESC)
    from collections import defaultdict
    player_matches = defaultdict(list)
    for row in all_rows:
        player_matches[row["player_id"]].append(row)

    print(f"  {len(player_matches)} Spieler mit Einsaetzen in Saison {season_id}")

    # --- Alte Eintraege loeschen ---
    with conn.cursor() as cur:
        cur.execute("DELETE FROM player_form WHERE season_id = %s", (season_id,))
    conn.commit()

    records = []
    for player_id, matches in player_matches.items():
        last_10 = matches[:10]  # bereits absteigend sortiert, neuestsest zuerst

        def weighted_form(n_games: int) -> float | None:
            subset = last_10[:n_games]
            if not subset:
                return None
            total_weight = 0.0
            total_score  = 0.0
            for pos, match in enumerate(subset):
                w = FORM_DECAY ** pos  # pos=0 = neuestes Spiel
                s = score_match(match)
                total_score  += s * w
                total_weight += w
            return round(total_score / total_weight, 2) if total_weight > 0 else None

        f5  = weighted_form(5)
        f10 = weighted_form(10)
        trend = round((f5 or 0.0) - (f10 or 0.0), 2)

        first = last_10[0]
        records.append((
            player_id,
            season_id,
            first["player_name"],
            first["team_name"],
            pos_map.get(player_id, "?"),
            f5,
            f10,
            trend,
            len(last_10),
            first["event_date"],
        ))

    sql = """
        INSERT INTO player_form
            (player_id, season_id, player_name, team_name, pos_group,
             form_5, form_10, trend, matches_used, last_match_date)
        VALUES %s
        ON CONFLICT (player_id, season_id) DO UPDATE SET
            player_name     = EXCLUDED.player_name,
            team_name       = EXCLUDED.team_name,
            pos_group       = EXCLUDED.pos_group,
            form_5          = EXCLUDED.form_5,
            form_10         = EXCLUDED.form_10,
            trend           = EXCLUDED.trend,
            matches_used    = EXCLUDED.matches_used,
            last_match_date = EXCLUDED.last_match_date,
            computed_at     = NOW()
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, records)
    conn.commit()
    print(f"  [OK] {len(records):,} Form-Indizes berechnet und gespeichert")


# ------------------------------------------------------------------ Validierung
def show_top_form(conn, season_id: int, n: int = 10):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT player_name, team_name, pos_group,
                   ROUND(form_5::numeric, 1)  AS f5,
                   ROUND(form_10::numeric, 1) AS f10,
                   ROUND(trend::numeric, 1)   AS trend,
                   matches_used
            FROM player_form
            WHERE season_id = %s
            ORDER BY form_5 DESC
            LIMIT %s
        """, (season_id, n))
        rows = cur.fetchall()

    if not rows:
        print("  [WARN] Keine Form-Daten gefunden")
        return

    print(f"\n  Top-{n} Spieler nach Form-5 (Saison {season_id}):")
    print(f"  {'Name':<25} {'Team':<20} {'Pos':<10} {'F5':>5} {'F10':>5} {'Trend':>6} {'#G':>3}")
    print("  " + "-" * 78)
    for name, team, pg, f5, f10, trend, mg in rows:
        arrow = "▲" if trend > 2 else ("▼" if trend < -2 else "─")
        print(f"  {name:<25} {team:<20} {pg:<10} {f5:>5.1f} {f10:>5.1f} {arrow}{abs(trend):>5.1f} {mg:>3}")


# ------------------------------------------------------------------ Main
def main():
    print("=" * 60)
    print("Form Index Analytics")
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
        raise SystemExit("Keine Saison gefunden. Bitte zuerst Matches laden.")
    print(f"  Saison: {season_id}")

    print("\nBerechne Form-Indizes ...")
    calculate_form(conn, season_id)

    show_top_form(conn, season_id)

    conn.close()
    print(f"\n{'=' * 60}")
    print("Fertig! Naechster Schritt: python3 api/form.py")
    print("=" * 60)


if __name__ == "__main__":
    main()
