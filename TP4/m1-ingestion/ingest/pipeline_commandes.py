"""Fonctions appelées par le DAG pipeline_commandes (PostgreSQL shop.commandes -> staging.commandes_raw)."""
import json
import logging
from datetime import datetime
from pathlib import Path

from ingest import commandes_pg
from ingest.orchestration import DATA_DIR

log = logging.getLogger(__name__)
DAG_ID = "pipeline_commandes"


def extract_commandes(start: datetime, end: datetime, data_dir: Path = DATA_DIR) -> str:
    """Lit les commandes modifiées dans [start, end) ; écrit le brut dans un fichier ; renvoie son chemin."""
    conn = commandes_pg.connect()
    try:
        rows = commandes_pg.fetch_between(conn, start, end)
    finally:
        conn.close()
    out = Path(data_dir) / DAG_ID / start.date().isoformat() / "commandes.raw.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(rows, default=str))
    log.info("intervalle [%s, %s) -> %d commandes modifiées", start, end, len(rows))
    return str(out)


def load_commandes_staging(raw_path: str, run_id: str) -> dict:
    """Une ligne de staging par version de commande ; une version déjà vue est comptée en doublon."""
    from ingest.db import connect
    from ingest.store import store_items

    rows = json.loads(Path(raw_path).read_text())
    with connect() as conn:
        ins, dup = store_items(conn, "commandes_raw", commandes_pg.SOURCE, commandes_pg.ENDPOINT, rows,
                               id_field="id", run_id=run_id)
    total = {"lues": len(rows), "inseres": ins, "doublons": dup}
    log.info("staging : %s", total)
    return total
