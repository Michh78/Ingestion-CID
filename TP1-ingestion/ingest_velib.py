import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from dotenv import load_dotenv
import oracledb
import requests

load_dotenv()

SOURCE = "velib"
URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"

DB = dict(
    user=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    dsn=os.environ["DB_DSN"],
)


def fetch() -> list[dict]:
    """Récupère la liste des stations depuis l'API Vélib' Métropole."""
    resp = requests.get(URL, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    return data["data"]["stations"]


def store(items: list[dict], run_id: str) -> tuple[int, int]:
    """Insère les objets dans staging.velib_raw et ignore les doublons (ORA-00001)."""
    inserees = 0
    doublons = 0

    with oracledb.connect(**DB) as conn:
        with conn.cursor() as cur:
            for item in items:
                external_id = str(item["station_id"])
                raw = json.dumps(item, sort_keys=True)
                payload_hash = hashlib.sha256(raw.encode()).hexdigest()

                try:
                    cur.execute(
                        "INSERT INTO velib_raw (source, endpoint, external_id, run_id, payload, payload_hash) "
                        "VALUES (:1, :2, :3, :4, :5, :6)",
                        [SOURCE, URL, external_id, run_id, raw, payload_hash],
                    )
                    inserees += 1
                except oracledb.IntegrityError as e:
                    if "ORA-00001" in str(e):
                        doublons += 1
                    else:
                        raise
        conn.commit()

    return inserees, doublons


if __name__ == "__main__":
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    inserees, doublons = store(fetch(), run_id)
    print(f"run {run_id}: {inserees} insérées, {doublons} doublons")