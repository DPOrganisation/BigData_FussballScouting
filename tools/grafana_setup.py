#!/usr/bin/env python3
"""
Grafana Setup — Dashboard-Datasource-UID umschreiben & bereitstellen
====================================================================

Das exportierte Dashboard (tools/grafana-dashboard-template.json) referenziert
seine PostgreSQL-Datasource über eine UID, die nur auf der Grafana-Instanz
existierte, auf der es erstellt wurde (hier: "ffpczlusixfr4a"). Auf einer
frischen Instanz gibt es diese UID nicht -> alle Panels zeigen
"Datasource not found".

Dieses Skript löst das Problem deklarativ zusammen mit dem Provisioning:

  1. Die Datasource wird über Provisioning mit einer FESTEN UID angelegt
     (grafana/provisioning/datasources/postgres.yml -> uid: scouting_postgres).
  2. Dieses Skript schreibt im Dashboard-Template JEDE Datasource-Referenz auf
     genau diese feste UID um (die eingebauten Quellen wie "-- Grafana --"
     bleiben unangetastet) und legt das Ergebnis im gemounteten
     Dashboard-Verzeichnis ab (grafana/dashboards/scouting-panel.json).

Grafana lädt die Datei beim Start (bzw. über den File-Watcher) automatisch.

Verwendung:
    python tools/grafana_setup.py            # nur UID-Swap + Datei schreiben
    python tools/grafana_setup.py --verify   # zusätzlich Grafana per API prüfen

Das v2-Dashboard-Format (dashboard.grafana.app/v2) lässt sich NICHT über die
klassische /api/dashboards/db-API importieren — deshalb der Weg über
File-Provisioning statt eines API-Imports.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

# --------------------------------------------------------------------- Pfade
REPO_ROOT = Path(__file__).resolve().parent.parent
TEMPLATE = REPO_ROOT / "tools" / "grafana-dashboard-template.json"
OUTPUT = REPO_ROOT / "grafana" / "dashboards" / "scouting-panel.json"

# Feste UID der provisionierten Postgres-Datasource
# (muss mit grafana/provisioning/datasources/postgres.yml übereinstimmen)
DATASOURCE_UID = "scouting_postgres"

# Grafana-Standardzugang (lokales Setup)
GRAFANA_URL = "http://localhost:3000"
GRAFANA_USER = "admin"
GRAFANA_PASS = "admin"

# Eingebaute Datasources, die NICHT umgeschrieben werden dürfen
BUILTIN_DATASOURCES = {"-- Grafana --", "-- Mixed --", "-- Dashboard --"}


def swap_datasource_uids(node, target_uid: str) -> int:
    """Läuft rekursiv durch das JSON und ersetzt in jeder Datasource-Referenz
    den Bezeichner durch die Ziel-UID. Gibt die Anzahl der Ersetzungen zurück."""
    count = 0
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "datasource" and isinstance(value, dict):
                # Referenz kann als {"name": ...}, {"uid": ...} oder {"type", "uid"} vorliegen
                current = value.get("name") or value.get("uid")
                if current and current not in BUILTIN_DATASOURCES:
                    value["name"] = target_uid
                    if "uid" in value:
                        value["uid"] = target_uid
                    count += 1
                # nicht weiter in diesen Knoten absteigen
                continue
            count += swap_datasource_uids(value, target_uid)
    elif isinstance(node, list):
        for item in node:
            count += swap_datasource_uids(item, target_uid)
    return count


def build_dashboard() -> int:
    """Template einlesen, UIDs umschreiben, Ergebnis schreiben."""
    if not TEMPLATE.exists():
        print(f"[FEHLER] Template nicht gefunden: {TEMPLATE}")
        sys.exit(1)

    with TEMPLATE.open("r", encoding="utf-8") as f:
        dashboard = json.load(f)

    swapped = swap_datasource_uids(dashboard, DATASOURCE_UID)

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("w", encoding="utf-8") as f:
        json.dump(dashboard, f, ensure_ascii=False, indent=2)

    print(f"[OK] {swapped} Datasource-Referenzen -> '{DATASOURCE_UID}' umgeschrieben")
    print(f"[OK] Dashboard geschrieben: {OUTPUT.relative_to(REPO_ROOT)}")
    return swapped


# --------------------------------------------------------------------- Verify
def verify(timeout: int = 60) -> bool:
    """Prüft per Grafana-API, dass die Instanz läuft, die Datasource existiert
    und das Dashboard provisioniert wurde. Benötigt 'requests'."""
    try:
        import requests
    except ImportError:
        print("[WARN] 'requests' nicht installiert — überspringe Verifikation.")
        return True

    auth = (GRAFANA_USER, GRAFANA_PASS)

    # 1) Health abwarten
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = requests.get(f"{GRAFANA_URL}/api/health", timeout=5)
            if r.status_code == 200:
                break
        except requests.RequestException:
            pass
        time.sleep(2)
    else:
        print(f"[WARN] Grafana unter {GRAFANA_URL} nicht erreichbar (Timeout).")
        return False

    ok = True

    # 2) Datasource vorhanden?
    try:
        r = requests.get(
            f"{GRAFANA_URL}/api/datasources/uid/{DATASOURCE_UID}",
            auth=auth, timeout=5,
        )
        if r.status_code == 200:
            print(f"[OK] Datasource '{DATASOURCE_UID}' ist angelegt.")
        else:
            print(f"[WARN] Datasource '{DATASOURCE_UID}' nicht gefunden "
                  f"(HTTP {r.status_code}). Provisioning evtl. noch nicht geladen.")
            ok = False
    except requests.RequestException as e:
        print(f"[WARN] Datasource-Check fehlgeschlagen: {e}")
        ok = False

    # 3) Dashboard provisioniert? (File-Watcher kann ein paar Sekunden brauchen)
    deadline = time.time() + 40
    found = False
    while time.time() < deadline:
        try:
            r = requests.get(
                f"{GRAFANA_URL}/api/search",
                params={"query": "Scouting Panel", "type": "dash-db"},
                auth=auth, timeout=5,
            )
            if r.status_code == 200 and r.json():
                found = True
                break
        except requests.RequestException:
            pass
        time.sleep(3)

    if found:
        print("[OK] Dashboard 'Scouting Panel' ist in Grafana geladen.")
    else:
        print("[WARN] Dashboard noch nicht sichtbar — der File-Provider lädt es "
              "spätestens nach 'updateIntervalSeconds' (30s) oder beim nächsten "
              "Grafana-Neustart.")
        ok = False

    return ok


def main():
    parser = argparse.ArgumentParser(
        description="Grafana-Dashboard mit korrekter Datasource-UID bereitstellen.")
    parser.add_argument("--verify", action="store_true",
                        help="Nach dem Schreiben per Grafana-API prüfen.")
    args = parser.parse_args()

    build_dashboard()

    print(f"\nGrafana:  {GRAFANA_URL}  ({GRAFANA_USER}/{GRAFANA_PASS})")
    print("Datasource & Dashboard werden über Provisioning automatisch geladen.")

    if args.verify:
        print("\n[Verifikation] Warte auf Grafana ...")
        verify()


if __name__ == "__main__":
    main()
