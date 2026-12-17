"""Extraction PostgreSQL (shop.commandes) par intervalle de updated_at.

    WHERE updated_at >= :start AND updated_at < :end

L'intervalle est à demi-ouvert : deux intervalles consécutifs ne se chevauchent pas et ne laissent aucun trou.
Le connecteur ne connaît pas l'heure courante : c'est l'appelant (le DAG, un backfill, un test) qui la fournit.
"""
import os
from datetime import datetime

SOURCE = "pg_shop"
ENDPOINT = "shop.public.commandes"

SQL_BETWEEN = """
SELECT *
FROM commandes
WHERE updated_at >= %(start)s AND updated_at < %(end)s
ORDER BY updated_at, id
"""


def connect():
    """Connexion PostgreSQL ; paramètres dans l'environnement (jamais dans le code)."""
    import psycopg2
    return psycopg2.connect(
        host=os.environ["PG_HOST"], port=os.environ.get("PG_PORT", "5432"),
        dbname=os.environ["PG_DB"], user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"],
        connect_timeout=10,
    )


def ping() -> bool:
    """Vrai si PostgreSQL répond."""
    try:
        with connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
        return True
    except Exception:       # psycopg2 importé à l'appel : on attrape large, c'est un simple test de disponibilité
        return False


def fetch_between(conn, start: datetime, end: datetime) -> list[dict]:
    """Les commandes dont updated_at est dans [start, end), une ligne = un dict (clé = nom de colonne)."""
    if end <= start:
        raise ValueError(f"intervalle vide ou inversé : [{start.isoformat()}, {end.isoformat()})")
    with conn.cursor() as cur:
        cur.execute(SQL_BETWEEN, {"start": start, "end": end})
        colonnes = [d[0] for d in cur.description]
        return [dict(zip(colonnes, row)) for row in cur.fetchall()]
