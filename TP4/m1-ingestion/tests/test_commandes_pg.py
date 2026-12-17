"""Le connecteur PostgreSQL envoie bien l'intervalle demandé (curseur simulé, sans base)."""
from datetime import datetime, timezone

import pytest

from ingest.commandes_pg import SQL_BETWEEN, fetch_between


class FakeCursor:
    description = [("id",), ("statut",), ("updated_at",)]

    def __init__(self, log):
        self.log = log

    def __enter__(self): return self
    def __exit__(self, *a): pass

    def execute(self, sql, params):
        self.log.append((sql, params))

    def fetchall(self):
        return [(1, "payee", datetime(2026, 12, 5, 10, tzinfo=timezone.utc))]


class FakeConn:
    def __init__(self): self.log = []
    def cursor(self): return FakeCursor(self.log)


def d(j):
    return datetime(2026, 12, j, tzinfo=timezone.utc)


def test_les_bornes_envoyees_sont_celles_demandees():
    conn = FakeConn()
    rows = fetch_between(conn, d(5), d(6))
    sql, params = conn.log[0]
    assert params == {"start": d(5), "end": d(6)}
    assert "updated_at >= %(start)s" in sql and "updated_at < %(end)s" in sql   # borne haute exclue
    assert rows == [{"id": 1, "statut": "payee", "updated_at": datetime(2026, 12, 5, 10, tzinfo=timezone.utc)}]


def test_aucune_horloge_dans_la_requete():
    assert "now" not in SQL_BETWEEN.lower() and "current_" not in SQL_BETWEEN.lower()


def test_intervalle_inverse_refuse():
    with pytest.raises(ValueError):
        fetch_between(FakeConn(), d(6), d(5))
