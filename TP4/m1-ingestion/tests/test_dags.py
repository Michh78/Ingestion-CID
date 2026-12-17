"""Les DAG s'importent sans erreur et ont la structure attendue (nécessite apache-airflow ; ignoré sinon)."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parent.parent / "dags"


@pytest.fixture(scope="module")
def bag():
    return DagBag(dag_folder=str(DAGS))


def test_aucune_erreur_d_import(bag):
    assert bag.import_errors == {}


def test_pipeline_meteo(bag):
    dag = bag.dags["pipeline_meteo"]
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.dagrun_timeout is not None
    assert set(dag.task_ids) == {"oracle_disponible", "lieux", "extraire", "valider", "charger_staging",
                                 "y_a_t_il_des_donnees", "transformer_integration", "construire_mart",
                                 "rien_a_charger", "rapport"}
    assert dag.get_task("rapport").trigger_rule == "none_failed_min_one_success"
    assert dag.get_task("oracle_disponible").mode == "reschedule"
    assert dag.get_task("extraire").retries == 3


def test_pas_de_logique_metier_dans_les_fichiers_dag():
    for f in DAGS.glob("*.py"):
        src = f.read_text()
        assert "now(" not in src            # aucune heure courante : seulement data_interval_start / end
        assert "password" not in src.lower()   # aucun identifiant dans le fichier DAG
