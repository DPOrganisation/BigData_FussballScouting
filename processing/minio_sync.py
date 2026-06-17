#!/usr/bin/env python3
"""
MinIO Sync — Lakehouse-Buckets anlegen & befüllen
=================================================

Legt die beiden Buckets an (falls noch nicht vorhanden) und lädt die lokal
erzeugten Daten in den Object Storage hoch:

    data/raw/      ->  Bucket MINIO_BUCKET_RAW      (Default: scouting-raw)
    data/curated/  ->  Bucket MINIO_BUCKET_CURATED  (Default: scouting-curated)

Die Objekt-Schlüssel spiegeln die Verzeichnisstruktur unter data/raw bzw.
data/curated (z. B. data/raw/bundesliga/meta/league.json -> bundesliga/meta/league.json).

Idempotent: Objekte, die bereits in gleicher Größe im Bucket liegen, werden
übersprungen. So ist ein erneuter Lauf günstig.

Verwendung:
    python processing/minio_sync.py
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_RAW = REPO_ROOT / "data" / "raw"
DATA_CURATED = REPO_ROOT / "data" / "curated"

load_dotenv(REPO_ROOT / ".env")

ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET_RAW = os.getenv("MINIO_BUCKET_RAW", "scouting-raw")
BUCKET_CURATED = os.getenv("MINIO_BUCKET_CURATED", "scouting-curated")


def get_client(retries: int = 6, wait: int = 5):
    """Verbindet zu MinIO mit Retry (Container braucht beim Start kurz)."""
    from minio import Minio

    secure = ENDPOINT.startswith("https://")
    host = ENDPOINT.replace("https://", "").replace("http://", "")

    last_err = None
    for attempt in range(1, retries + 1):
        try:
            client = Minio(host, access_key=ACCESS_KEY, secret_key=SECRET_KEY,
                           secure=secure)
            client.list_buckets()  # Verbindungs-Check
            return client
        except Exception as e:  # noqa: BLE001
            last_err = e
            print(f"   MinIO ({host}) nicht erreichbar "
                  f"(Versuch {attempt}/{retries}) — warte {wait}s ...")
            time.sleep(wait)
    print(f"[FEHLER] MinIO ({host}) nicht erreichbar: {last_err}")
    sys.exit(1)


def ensure_bucket(client, name: str) -> None:
    if client.bucket_exists(name):
        print(f"   [=] Bucket '{name}' existiert bereits")
    else:
        client.make_bucket(name)
        print(f"   [+] Bucket '{name}' angelegt")


def upload_dir(client, bucket: str, root: Path) -> None:
    """Lädt alle Dateien unter `root` rekursiv in `bucket`. Schlüssel = Pfad
    relativ zu `root`. Unveränderte Objekte (gleiche Größe) werden übersprungen."""
    if not root.exists():
        print(f"   [WARN] Quelle fehlt, übersprungen: "
              f"{root.relative_to(REPO_ROOT)} (erst Pipeline ausführen?)")
        return

    uploaded = skipped = 0
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        key = path.relative_to(root).as_posix()
        size = path.stat().st_size
        try:
            stat = client.stat_object(bucket, key)
            if stat.size == size:
                skipped += 1
                continue
        except Exception:  # noqa: BLE001 — Objekt existiert (noch) nicht
            pass
        client.fput_object(bucket, key, str(path))
        uploaded += 1

    print(f"   -> {bucket}: {uploaded} hochgeladen, "
          f"{skipped} übersprungen (unverändert)")


def main() -> None:
    print("=" * 60)
    print("MinIO Sync — Buckets anlegen & befüllen")
    print(f"Endpoint: {ENDPOINT}")
    print("=" * 60)

    try:
        import minio  # noqa: F401
    except ImportError:
        print("[FEHLER] Paket 'minio' fehlt. Bitte: pip install -r requirements.txt")
        sys.exit(1)

    client = get_client()

    print("\n[1/2] Buckets sicherstellen ...")
    ensure_bucket(client, BUCKET_RAW)
    ensure_bucket(client, BUCKET_CURATED)

    print("\n[2/2] Daten hochladen ...")
    upload_dir(client, BUCKET_RAW, DATA_RAW)
    upload_dir(client, BUCKET_CURATED, DATA_CURATED)

    print("\n[OK] MinIO-Sync abgeschlossen. Konsole: http://localhost:9001")


if __name__ == "__main__":
    main()
