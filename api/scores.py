#!/usr/bin/env python3
"""
Scouting Score API — FastAPI
=============================
Endpunkte:
  GET /api/scores                        - Liste mit Filtern
  GET /api/scores/{player_id}            - Einzelspieler
  GET /api/scores/player/{player_id}/history  - Score-Verlauf
  GET /api/health                        - Healthcheck
  GET /docs                              - Swagger UI
  GET /redoc                             - ReDoc

Start:
    uvicorn api.scores:app --host 127.0.0.1 --port 8001 --reload
    PORT=9000 uvicorn api.scores:app --host 127.0.0.1 --port 8001
"""

import json
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Optional, Literal

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

load_dotenv()

# ------------------------------------------------------------------ Config
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", 5432))
PG_DB   = os.getenv("POSTGRES_DB", "scouting")
PG_USER = os.getenv("POSTGRES_USER", "scouting")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "scouting")

MAX_LIMIT = 200
DEF_LIMIT = 50

VALID_POS_GROUPS = {"FWD", "MID_OFF", "MID_CEN", "MID_DEF", "DEF_WIDE", "DEF_CEN", "GK"}

# ------------------------------------------------------------------ DB
def get_conn():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        dbname=PG_DB, user=PG_USER, password=PG_PASS,
        options="-c client_encoding=UTF8",
        cursor_factory=psycopg2.extras.RealDictCursor,
    )

def get_latest_season(conn) -> Optional[int]:
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(season_id) AS s FROM player_scores")
        row = cur.fetchone()
        return row["s"] if row else None

# ------------------------------------------------------------------ Startup
@asynccontextmanager
async def lifespan(app: FastAPI):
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
    yield

# ------------------------------------------------------------------ App
app = FastAPI(
    title="Scouting Score API",
    description="Liefert Scouting Scores, Form-Indizes und Similarity-Scores fuer Bundesliga-Spieler.",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "OPTIONS"],
    allow_headers=["*"],
)

# ------------------------------------------------------------------ Models
class ScoreMeta(BaseModel):
    total: int
    limit: int
    offset: int
    season_id: int

class ScoresListResponse(BaseModel):
    data: list[dict[str, Any]]
    meta: ScoreMeta

# ------------------------------------------------------------------ Routes

@app.get("/api/health", tags=["System"])
def health():
    """Healthcheck — gibt Status der API zurueck."""
    return {"status": "ok", "service": "scores-api", "version": "2.0.0"}


@app.get("/api/scores", tags=["Scores"], summary="Spieler-Scores Liste")
def list_scores(
    season_id: Optional[int]   = Query(None, description="Saison-ID (default: aktuellste)"),
    pos_group: Optional[str]   = Query(None, description="Positionsgruppe: FWD, MID_CEN, MID_OFF, MID_DEF, DEF_WIDE, DEF_CEN, GK"),
    team_name: Optional[str]   = Query(None, description="Teamname (Teilsuche, case-insensitive)"),
    min_score: Optional[float] = Query(None, ge=0, le=100, description="Mindest-Score (0-100)"),
    limit: int                 = Query(DEF_LIMIT, ge=1, le=MAX_LIMIT, description="Max. Ergebnisse"),
    offset: int                = Query(0, ge=0, description="Pagination Offset"),
    order: Literal["desc", "asc"] = Query("desc", description="Sortierung nach scouting_score"),
):
    """
    Liefert Scouting Scores aller Spieler mit optionalen Filtern.
    Standardmaessig wird die aktuellste verfuegbare Saison verwendet.
    """
    if pos_group and pos_group.upper() not in VALID_POS_GROUPS:
        raise HTTPException(400, f"Ungueltige pos_group. Erlaubt: {sorted(VALID_POS_GROUPS)}")

    order_sql = "DESC" if order == "desc" else "ASC"

    try:
        conn = get_conn()
    except Exception as e:
        raise HTTPException(503, f"DB nicht erreichbar: {e}")

    try:
        if season_id is None:
            season_id = get_latest_season(conn)
        if season_id is None:
            return {"data": [], "meta": {"total": 0, "limit": limit, "offset": offset, "season_id": None}}

        where = ["season_id = %s"]
        values: list = [season_id]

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
            cur.execute(f"SELECT COUNT(*) AS n FROM player_scores WHERE {where_sql}", values)
            total = cur.fetchone()["n"]

            cur.execute(
                f"""
                SELECT player_id, season_id, player_name, team_name,
                       position, pos_group, total_minutes, matches_played,
                       has_xg, ROUND(scouting_score::numeric, 1) AS scouting_score,
                       score_details, computed_at
                FROM player_scores
                WHERE {where_sql}
                ORDER BY scouting_score {order_sql}
                LIMIT %s OFFSET %s
                """,
                values + [limit, offset],
            )
            rows = cur.fetchall()

        return {
            "data": [dict(r) for r in rows],
            "meta": {"total": total, "limit": limit, "offset": offset, "season_id": season_id},
        }
    finally:
        conn.close()


@app.get("/api/scores/player/{player_id}/history", tags=["Scores"], summary="Score-Verlauf eines Spielers")
def player_history(player_id: int):
    """
    Liefert den Score-Verlauf eines Spielers ueber alle verfuegbaren Saisons.
    """
    try:
        conn = get_conn()
    except Exception as e:
        raise HTTPException(503, f"DB nicht erreichbar: {e}")

    try:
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
            raise HTTPException(404, f"Kein Score-Verlauf fuer Spieler {player_id}")

        return {
            "player_id": player_id,
            "player_name": rows[0]["player_name"],
            "history": [dict(r) for r in rows],
        }
    finally:
        conn.close()


@app.get("/api/scores/{player_id}", tags=["Scores"], summary="Score eines einzelnen Spielers")
def single_score(
    player_id: int,
    season_id: Optional[int] = Query(None, description="Saison-ID (default: aktuellste)"),
):
    """
    Liefert den Scouting Score und alle Score-Details fuer einen einzelnen Spieler.
    """
    try:
        conn = get_conn()
    except Exception as e:
        raise HTTPException(503, f"DB nicht erreichbar: {e}")

    try:
        if season_id is None:
            season_id = get_latest_season(conn)
        if season_id is None:
            raise HTTPException(404, "Keine Scores vorhanden")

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
            raise HTTPException(404, f"Spieler {player_id} in Saison {season_id} nicht gefunden")

        return dict(row)
    finally:
        conn.close()
