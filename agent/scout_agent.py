import re, sys, psycopg2

# ---------- DB-Verbindung (read-only, UTF-8) ----------
DB = dict(host="host.docker.internal", dbname="scouting",
          user="scouting", password="scouting", client_encoding="utf8")

HELP = """
Verfuegbare Befehle:
  Befehle / Hilfe                          - diese Uebersicht
  Top 10 nach Score                        - beste Scouting Scores
  Top 10 nach Toren                        - meiste Tore (+ Assists)
  Top 10 nach Minuten                      - meiste Spielminuten
  Steigende Form / Aufsteiger              - Spieler mit steigendem Form-Trend
  Vergleiche <Spieler A> und <Spieler B>   - zwei Spieler gegenueberstellen
  Finde Spieler unter <Alter>              - z.B. 'Finde Spieler unter 21'
  Alle Spieler aus <Team>                  - z.B. 'Alle Spieler aus Wolfsburg'
  Aehnliche Spieler zu <Spieler>           - Spielstil-Similarity
  U23-Spieler nach Toren                   - beste Talente (<=23) nach Toren
Beenden: leere Eingabe.
"""

# ---------- Tool: read-only SQL ausfuehren ----------
def run_sql(sql):
    # Guardrail 1: nur SELECT
    if not re.match(r"^\s*select\b", sql, re.IGNORECASE):
        raise ValueError("Nur SELECT-Abfragen erlaubt.")
    # Guardrail 2: keine Multi-Statements
    if re.search(r";\s*\S", sql):
        raise ValueError("Mehrere Statements nicht erlaubt.")
    # Guardrail 3: keine schreibenden Schluesselwoerter
    if re.search(r"\b(insert|update|delete|drop|alter|create|truncate|grant)\b",
                 sql, re.IGNORECASE):
        raise ValueError("Schreibende Operationen sind verboten.")
    conn = psycopg2.connect(**DB)
    conn.set_session(readonly=True)          # Guardrail 4: Verbindung read-only
    cur = conn.cursor()
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    cur.close(); conn.close()
    return cols, rows

# ---------- NL -> SQL (regelbasierter Intent-Router, ohne LLM) ----------
def question_to_sql(question):
    q = question.lower()

    # Vergleiche A und B
    if "vergleich" in q or "compare" in q:
        m = re.search(r"(?:vergleiche?|compare)\s+(.+?)\s+(?:und|mit|vs|and)\s+(.+)",
                      question, re.IGNORECASE)
        if not m:
            raise ValueError("Bitte zwei Namen angeben, z.B. 'Vergleiche X und Y'.")
        a = m.group(1).strip(" \"'“”")
        b = m.group(2).strip(" \"'“”.?!")
        return ("SELECT player_name, ROUND(scouting_score::numeric,2) AS score, position, "
                "team_name, total_minutes, matches_played "
                "FROM player_scores "
                f"WHERE player_name ILIKE '%{a}%' OR player_name ILIKE '%{b}%' "
                "ORDER BY scouting_score DESC")

    # Aehnliche Spieler zu X
    if "ähnlich" in q or "aehnlich" in q or "similar" in q:
        m = re.search(r"(?:zu|to)\s+(.+?)[\.\?!]*$", question.strip(), re.IGNORECASE)
        name = m.group(1).strip(" \"'“”") if m else ""
        return ("SELECT similar_name, ROUND(similarity_score::numeric,3) AS similarity, "
                "similar_pos_group "
                "FROM player_similarity "
                f"WHERE player_name ILIKE '%{name}%' "
                "ORDER BY similarity_score DESC LIMIT 10")

    # Alle Spieler aus <Team>
    if re.search(r"\baus\s+\S", q):
        m = re.search(r"\baus\s+(.+?)[\.\?!]*$", question, re.IGNORECASE)
        team = m.group(1).strip(" \"'“”")
        return ("SELECT name, position, team_name, nationality "
                "FROM players "
                f"WHERE team_name ILIKE '%{team}%' "
                "ORDER BY name LIMIT 50")

    # Finde Spieler unter <Alter>
    if "unter" in q and re.search(r"\d", q):
        n = int(re.search(r"(\d+)", q).group(1))
        return ("SELECT name, "
                "date_part('year', age(CURRENT_DATE, date_of_birth::date))::int AS alter_jahre, "
                "position, team_name "
                "FROM players "
                "WHERE date_of_birth ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' "
                f"AND date_part('year', age(CURRENT_DATE, date_of_birth::date))::int < {n} "
                "ORDER BY alter_jahre ASC LIMIT 30")

    # U23-Spieler mit den meisten Toren
    if "u23" in q or "u-23" in q:
        return ("SELECT p.name, "
                "date_part('year', age(CURRENT_DATE, p.date_of_birth::date))::int AS alter_jahre, "
                "p.position, p.team_name, "
                "SUM(s.goals) AS tore, SUM(s.assists) AS assists "
                "FROM players p "
                "JOIN player_match_stats s ON s.player_id = p.player_id "
                "WHERE p.date_of_birth ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' "
                "AND date_part('year', age(CURRENT_DATE, p.date_of_birth::date))::int <= 23 "
                "GROUP BY p.name, p.date_of_birth, p.position, p.team_name "
                "ORDER BY tore DESC LIMIT 10")

    # Spieler mit steigender Form (Talent-Scan)
    if "form" in q or "aufsteiger" in q or "steigend" in q or "trend" in q:
        return ("SELECT player_name, pos_group, team_name, "
                "ROUND(form_5::numeric,2) AS form_5, "
                "ROUND(form_10::numeric,2) AS form_10, "
                "ROUND(trend::numeric,2) AS trend "
                "FROM player_form "
                "WHERE trend > 0 "
                "ORDER BY trend DESC, form_5 DESC LIMIT 15")

    # Top 10 nach Toren
    if "tor" in q or "goal" in q:
        return ("SELECT player_name, SUM(goals) AS tore, SUM(assists) AS assists "
                "FROM player_match_stats "
                "GROUP BY player_id, player_name "
                "ORDER BY tore DESC LIMIT 10")

    # Top 10 nach Minuten
    if "minut" in q:
        return ("SELECT player_name, total_minutes, matches_played, team_name "
                "FROM player_scores "
                "ORDER BY total_minutes DESC LIMIT 10")

    # Top 10 nach Scouting Score
    if "score" in q or "scouting" in q or "top" in q or "beste" in q:
        return ("SELECT player_name, ROUND(scouting_score::numeric, 2) AS scouting_score, "
                "position, team_name "
                "FROM player_scores "
                "WHERE scouting_score IS NOT NULL "
                "ORDER BY scouting_score DESC LIMIT 10")

    raise ValueError("Frage nicht erkannt. Tippe 'Befehle' fuer die Liste.")

# ---------- Antwort zusammenstellen ----------
def answer(question):
    q = question.lower()
    if any(k in q for k in ("befehl", "hilfe", "help", "kommando", "commands")) \
            or q.strip() in ("?", "menu", "menü"):
        print(HELP)
        return
    sql = question_to_sql(question)
    print("\nSQL:", sql)
    cols, rows = run_sql(sql)
    print("\nErgebnis:")
    print(" | ".join(cols))
    print("-" * 70)
    if not rows:
        print("(keine Treffer)")
    for r in rows:
        print(" | ".join("" if x is None else str(x) for x in r))
    print(f"\n{len(rows)} Zeile(n).")
    return rows

if __name__ == "__main__":
    if len(sys.argv) > 1:                      # eine Frage als Argument
        answer(" ".join(sys.argv[1:]))
    else:                                      # interaktiv
        print("Scout-Agent (regelbasiert, read-only). 'Befehle' = Hilfe, leere Eingabe = Ende.")
        while True:
            try:
                q = input("\n> ").strip()
            except EOFError:
                break
            if not q:
                break
            try:
                answer(q)
            except Exception as e:
                print("Fehler:", e)
