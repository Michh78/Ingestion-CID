"""Alerte d'échec, paramètres de fiabilité et fonctions de tâche : testables sans Airflow."""
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import responses

from ingest.meteo_hourly import URL
from ingest.orchestration import DEFAULT_ARGS, alerte_echec, ecrire_alerte
from ingest.pipeline_meteo import extract_meteo, lieux_from_config, validate_meteo


def test_alerte_ecrit_toutes_les_colonnes(tmp_path):
    ecrire_alerte("pipeline_meteo", "extraire", "manual__x", 4, RuntimeError("boom"),
                  data_dir=tmp_path, now=datetime(2026, 12, 17, 13, 0, tzinfo=timezone.utc))
    ligne = (tmp_path / "alertes.log").read_text()
    for attendu in ["2026-12-17T13:00:00+00:00", "dag=pipeline_meteo", "task=extraire",
                    "run=manual__x", "tentative=4", "boom"]:
        assert attendu in ligne


def test_callback_lit_le_contexte_airflow(tmp_path, monkeypatch):
    monkeypatch.setattr("ingest.orchestration.DATA_DIR", tmp_path)
    ti = SimpleNamespace(dag_id="d", task_id="t", try_number=2)
    alerte_echec({"task_instance": ti, "run_id": "r1", "exception": ValueError("x")})
    assert "dag=d task=t run=r1 tentative=2" in (tmp_path / "alertes.log").read_text()


def test_parametres_de_fiabilite():
    assert DEFAULT_ARGS["retries"] == 3
    assert DEFAULT_ARGS["retry_exponential_backoff"] is True
    assert DEFAULT_ARGS["retry_delay"] >= timedelta(seconds=1)       # 0 s = retries instantanés
    assert DEFAULT_ARGS["execution_timeout"] is not None
    assert callable(DEFAULT_ARGS["on_failure_callback"])


def test_lieux_from_config():
    cfg = {"lieux": {"paris": [48.85, 2.35]}}
    assert lieux_from_config(cfg) == [{"lieu": "paris", "lat": 48.85, "lon": 2.35}]


@responses.activate
def test_extract_meteo_ecrit_le_fichier_du_jour_de_l_intervalle(tmp_path):
    heures = [f"2026-12-05T{h:02d}:00" for h in range(24)] + ["2026-12-06T00:00"]
    responses.get(URL, json={"latitude": 1, "longitude": 2, "hourly": {
        "time": heures, "temperature_2m": [1.0] * 25, "wind_speed_10m": [2.0] * 25}})
    start = datetime(2026, 12, 5, tzinfo=timezone.utc)
    chemin = extract_meteo({"lieu": "paris", "lat": 48.85, "lon": 2.35}, start, start + timedelta(days=1), tmp_path)
    assert "2026-12-05" in chemin                                   # le jour du run, pas celui d'aujourd'hui
    assert len(json.loads(open(chemin).read())) == 24
    assert responses.calls[0].request.params["start_date"] == "2026-12-05"
    v = validate_meteo(chemin)
    assert v["n_valid"] == 24 and v["n_rejects"] == 0
