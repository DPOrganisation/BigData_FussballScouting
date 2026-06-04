#!/usr/bin/env python3
"""
GET /api/scores  -  Scouting Score API
=======================================
Liefert Scouting Scores aus der Tabelle `player_scores`.

Endpunkte:
  GET /api/scores
    ?season_id=<int>       - Filter Saison (default: aktuellste)
    ?pos_group=<str>       - Filter Positionsgruppe (FWD, MID_CEN, ...)
    ?team_name=<str>       - Filter Team (ILIKE-Suche)
    ?min_score=<float>     - Mindest-Score (0-100)
    ?limit=<int>           - Max. Ergebnisse (default: 50, max: 200)
    ?offset=<int>          - Pagination Offset (default: 0)
    ?order=desc|asc        - Sortierung nach scouting_score (default: desc)

  GET /api/scores/<player_id>
    - Score + Details eines einzelnen Spielers (aktuellste Saison)
    ?season_id=<int>       - optionaler Saison-Override

  GET /api/scores/player/<player_id>/history
    - Score-Verlauf ueber alle Saisons

Start:
    python3 api/scores.py          # Port 8001
    PORT=9000 python3 api/scores.py

Abhaengigkeiten:
    pip install psycopg2-binary python-dotenv
    (kein Flask/FastAPI noetig - reines http.server)
"""

import json
import os
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs
from dotenv import load_dotenv

load_dotenv()

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    raise SystemExit("pip install psycopg2-binary")

# ------------------------------------------------------------------ Config
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", 5432))
PG_DB   = os.getenv("POSTGRES_DB",   "scouting")
PG_USER = os.getenv("POSTGRES_USER",  "scouting")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "scouting")
API_PORT = int(os.getenv("PORT", 8001))

MAX_LIMIT   = 200
DEF_LIMIT   = 50

VALID_POS_GROUPS = {"FWD", "MID_OFF", "MID_CEN", "MID_DEF", "DEF_WIDE", "DEF_CEN", "GK"}


# ------------------------------------------------------------------ DB
def get_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS,
        cursor_factory=psycopg2.extras.RealDictCursor,
    )


def get_latest_season(conn) -> int | None:
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(season_id) AS s FROM player_scores")
        row = cur.fetchone()
        return row["s"] if row else None


# ------------------------------------------------------------------ Handler
class ScoresHandler(BaseHTTPRequestHandler):

    def log_message(self, fmt, *args):  # suppress default stderr noise
        print(f"  {self.address_string()} - {fmt % args}")

    def send_json(self, data: dict | list, status: int = 200):
        body = json.dumps(data, default=str, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", len(body))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def send_error_json(self, status: int, message: str):
        self.send_json({"error": message}, status)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        parsed  = urlparse(self.path)
        path    = parsed.path.rstrip("/")
        params  = parse_qs(parsed.query)

        def qp(key, default=None, cast=str):
            val = params.get(key, [default])[0]
            if val is None:
                return None
            try:
                return cast(val)
            except (ValueError, TypeError):
                return default

        try:
            conn = get_conn()
        except Exception as e:
            self.send_error_json(503, f"DB nicht erreichbar: {e}")
            return

        try:
            # ---- GET /api/scores/<player_id>/history
            if path.startswith("/api/scores/player/") and path.endswith("/history"):
                parts = path.split("/")
                try:
                    player_id = int(parts[4])
                except (IndexError, ValueError):
                    self.send_error_json(400, "Ungueltige player_id")
                    return
                self._handle_history(conn, player_id)

            # ---- GET /api/scores/<player_id>  (numerisch)
            elif path.startswith("/api/scores/") and path[len("/api/scores/"):].lstrip("-").isdigit():
                player_id = int(path[len("/api/scores/"):])
                season_id = qp("season_id", cast=int)
                self._handle_single(conn, player_id, season_id)

            # ---- GET /api/scores
            elif path == "/api/scores":
                self._handle_list(conn, params, qp)

            # ---- GET /api/health
            elif path == "/api/health":
                self.send_json({"status": "ok", "service": "scores-api"})

            else:
                self.send_error_json(404, "Endpunkt nicht gefunden")

        except Exception as e:
            self.send_error_json(500, str(e))
        finally:
            conn.close()

    # ---------------------------------------------------------------- List
    def _handle_list(self, conn, params, qp):
        season_id = qp("season_id", cast=int)
        pos_group = qp("pos_group")
        team_name = qp("team_name")
        min_score = qp("min_score", cast=float)
        limit     = min(qp("limit", DEF_LIMIT, cast=int), MAX_LIMIT)
        offset    = max(qp("offset", 0, cast=int), 0)
        order     = "ASC" if qp("order", "desc").lower() == "asc" else "DESC"

        if pos_group and pos_group.upper() not in VALID_POS_GROUPS:
            self.send_error_json(400, f"Ungueltige pos_group. Erlaubt: {sorted(VALID_POS_GROUPS)}")
            return

        if season_id is None:
            season_id = get_latest_season(conn)
        if season_id is None:
            self.send_json({"data": [], "meta": {"total": 0}})
            return

        where  = ["season_id = %s"]
        values = [season_id]

        if pos_group:
            where.append("pos_group = %s")
            values.append(pos_group.upper())
        if team_name:
            where.append("team_name ILIKE %s")
            values.append(f"%{team_name}%")
        if min_score is not None:
            where.append("scouting_score >= %s")
            values.append(min_score)

        where_sql = " AND ".join(where)

        with conn.cursor() as cur:
            # Gesamt-Count
            cur.execute(f"SELECT COUNT(*) AS n FROM player_scores WHERE {where_sql}", values)
            total = cur.fetchone()["n"]

            # Daten
            cur.execute(
                f"""
                SELECT player_id, season_id, player_name, team_name,
                       position, pos_group, total_minutes, matches_played,
                       has_xg, ROUND(scouting_score::numeric, 1) AS scouting_score,
                       score_details, computed_at
                FROM player_scores
                WHERE {where_sql}
                ORDER BY scouting_score {order}
                LIMIT %s OFFSET %s
                """,
                values + [limit, offset],
            )
            rows = cur.fetchall()

        self.send_json({
            "data": [dict(r) for r in rows],
            "meta": {
                "total":     total,
                "limit":     limit,
                "offset":    offset,
                "season_id": season_id,
            },
        })

    # ---------------------------------------------------------------- Single
    def _handle_single(self, conn, player_id: int, season_id: int | None):
        if season_id is None:
            season_id = get_latest_season(conn)
        if season_id is None:
            self.send_error_json(404, "Keine Scores vorhanden")
            return

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT player_id, season_id, player_name, team_name,
                       position, pos_group, total_minutes, matches_played,
                       has_xg, ROUND(scouting_score::numeric, 1) AS scouting_score,
                       score_details, computed_at
                FROM player_scores
                WHERE player_id = %s AND season_id = %s
                """,
                (player_id, season_id),
            )
            row = cur.fetchone()

        if not row:
            self.send_error_json(404, f"Spieler {player_id} in Saison {season_id} nicht gefunden")
            return

        self.send_json(dict(row))

    # ---------------------------------------------------------------- History
    def _handle_history(self, conn, player_id: int):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT season_id, player_name, team_name, position, pos_group,
                       total_minutes, matches_played, has_xg,
                       ROUND(scouting_score::numeric, 1) AS scouting_score,
                       computed_at
                FROM player_scores
                WHERE player_id = %s
                ORDER BY season_id ASC
                """,
                (player_id,),
            )
            rows = cur.fetchall()

        if not rows:
            self.send_error_json(404, f"Kein Score-Verlauf fuer Spieler {player_id}")
            return

        self.send_json({
            "player_id": player_id,
            "player_name": rows[0]["player_name"],
            "history": [dict(r) for r in rows],
        })


# ------------------------------------------------------------------ Main
def main():
    print("=" * 50)
    print(f"Scores API  ->  http://localhost:{API_PORT}/api/scores")
    print("=" * 50)

    # Warte auf DB
    for attempt in range(1, 7):
        try:
            conn = get_conn()
            conn.close()
            print(f"  [OK] DB erreichbar (Versuch {attempt})")
            break
        except Exception:
            print(f"  [WAIT] DB nicht bereit ({attempt}/6) ...")
            time.sleep(5)
    else:
        raise SystemExit("PostgreSQL nicht erreichbar.")

    server = HTTPServer(("0.0.0.0", API_PORT), ScoresHandler)
    print(f"  Listening on 0.0.0.0:{API_PORT} ...")
    print()
    print("  Beispiele:")
    print(f"    curl 'http://localhost:{API_PORT}/api/scores?pos_group=FWD&limit=10'")
    print(f"    curl 'http://localhost:{API_PORT}/api/scores?team_name=Bayern&order=desc'")
    print(f"    curl 'http://localhost:{API_PORT}/api/scores/<player_id>'")
    print(f"    curl 'http://localhost:{API_PORT}/api/scores/player/<player_id>/history'")
    print(f"    curl 'http://localhost:{API_PORT}/api/health'")
    print()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n  Server gestoppt.")


if __name__ == "__main__":
    main()
