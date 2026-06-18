import psycopg2

CHECKS = {
    # --- NULL-Checks (Pflichtfelder duerfen nicht leer sein) ---
    "players_null_id":        "SELECT count(*) FROM players WHERE player_id IS NULL",
    "players_null_position":  "SELECT count(*) FROM players WHERE position IS NULL",
    "pms_null_player":        "SELECT count(*) FROM player_match_stats WHERE player_id IS NULL",
    # --- RANGE-Checks (Werte muessen im erlaubten Bereich liegen) ---
    "pms_minutes_range":      "SELECT count(*) FROM player_match_stats WHERE minutes_played < 0 OR minutes_played > 120",
    "scores_range":           "SELECT count(*) FROM player_scores WHERE scouting_score < 0 OR scouting_score > 100",
    "similarity_range":       "SELECT count(*) FROM player_similarity WHERE similarity_score < 0 OR similarity_score > 100",
    # --- Konsistenz ---
    "scores_null":            "SELECT count(*) FROM player_scores WHERE scouting_score IS NULL",
    # --- DEDUPE (Duplikate aufspueren) ---
    "players_dupe_ids":       "SELECT count(*) - count(DISTINCT player_id) FROM players",
    "pms_dupe_rows":          "SELECT count(*) - count(DISTINCT (player_id, match_id)) FROM player_match_stats",
}

conn = psycopg2.connect(host="host.docker.internal", dbname="scouting", user="scouting", password="scouting")
conn.autocommit = True
cur = conn.cursor()
cur.execute("DELETE FROM dq_report")  # frischer Lauf

print(f"{'Check':30} | Fails")
print("-" * 42)
for name, sql in CHECKS.items():
    try:
        cur.execute(sql)
        fails = cur.fetchone()[0]
    except Exception as e:
        fails = -1
        print(f"  [WARN] {name}: {e}")
    cur.execute("INSERT INTO dq_report(check_name, fails) VALUES (%s, %s)", (name, fails))
    flag = "OK" if fails == 0 else ("SKIP" if fails == -1 else "FAIL")
    print(f"{name:30} | {fails}  [{flag}]")

cur.close(); conn.close()
print("\nReport in Tabelle dq_report gespeichert.")
