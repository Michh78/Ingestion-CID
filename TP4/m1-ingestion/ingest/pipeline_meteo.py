"""Fonctions appelées par le DAG pipeline_meteo. Le DAG décide QUAND ; ici on fait le travail.

Chaque fonction reçoit explicitement son intervalle logique : aucune n'appelle now().
Les données passent par des fichiers (jamais par XCom) ; on renvoie des chemins et des compteurs.
"""
import json
import logging
from datetime import datetime
from pathlib import Path

import requests

from ingest.orchestration import DATA_DIR

log = logging.getLogger(__name__)
DAG_ID = "pipeline_meteo"


def lieux_from_config(config: dict) -> list[dict]:
    """Variable meteo_config = {"lieux": {"paris": [48.85, 2.35], ...}}  ->  une entrée par lieu."""
    return [{"lieu": nom, "lat": lat, "lon": lon} for nom, (lat, lon) in config["lieux"].items()]


def extract_meteo(lieu: dict, start: datetime, end: datetime, data_dir: Path = DATA_DIR) -> str:
    """Appelle l'API pour l'intervalle [start, end) ; écrit le brut dans un fichier ; renvoie son chemin."""
    from ingest.meteo_hourly import fetch_interval
    items = fetch_interval(requests.Session(), lieu["lieu"], lieu["lat"], lieu["lon"], start, end)
    out = Path(data_dir) / DAG_ID / start.date().isoformat() / f"{lieu['lieu']}.raw.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(items))
    log.info("%s : intervalle [%s, %s) -> %d observations horaires", lieu["lieu"], start, end, len(items))
    return str(out)


def validate_meteo(raw_path: str) -> dict:
    """Sépare valides et rejets (dead-letter) ; écrit deux fichiers ; renvoie chemins et compteurs."""
    from ingest.validate import split_valid
    valid, rejects = split_valid(json.loads(Path(raw_path).read_text()))
    base = raw_path.removesuffix(".raw.json")
    Path(f"{base}.valid.json").write_text(json.dumps(valid))
    Path(f"{base}.rejects.json").write_text(json.dumps([{"obj": o, "reason": r} for o, r in rejects]))
    return {"valid": f"{base}.valid.json", "rejects": f"{base}.rejects.json",
            "n_valid": len(valid), "n_rejects": len(rejects)}


def load_meteo_staging(resultats: list[dict], run_id: str) -> dict:
    """Charge valides et rejets en staging, une seule connexion. Renvoie {inseres, doublons, rejetes}."""
    from ingest.db import connect
    from ingest.meteo import store_rejects
    from ingest.meteo_hourly import SOURCE, URL
    from ingest.store import store_items

    total = {"inseres": 0, "doublons": 0, "rejetes": 0}
    with connect() as conn:
        for r in resultats:
            valid = json.loads(Path(r["valid"]).read_text())
            rejects = [(x["obj"], x["reason"]) for x in json.loads(Path(r["rejects"]).read_text())]
            ins, dup = store_items(conn, "meteo_raw", SOURCE, URL, valid, id_field="external_id", run_id=run_id)
            store_rejects(conn, rejects, run_id)
            total["inseres"] += ins
            total["doublons"] += dup
            total["rejetes"] += len(rejects)
    log.info("staging : %s", total)
    return total
