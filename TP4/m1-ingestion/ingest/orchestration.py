"""Ce qui est commun à tous les DAG : paramètres de fiabilité et alerte d'échec.

Aucun import Airflow ici (le callback reçoit le contexte sous forme de dict) : ce module se teste sans Airflow.
Chaque valeur de DEFAULT_ARGS est justifiée dans le README (section « Fiabilité »).
"""
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))


def ecrire_alerte(dag_id: str, task_id: str, run_id: str, try_number: int, exception, *,
                  data_dir: Path | None = None, now: datetime | None = None) -> str:
    """Ajoute une ligne à alertes.log : horodatage, DAG, tâche, run, numéro d'essai, exception."""
    ligne = (f"{(now or datetime.now(timezone.utc)).isoformat()} ÉCHEC dag={dag_id} task={task_id} "
             f"run={run_id} tentative={try_number} erreur={exception!r}\n")
    dossier = Path(data_dir) if data_dir else DATA_DIR
    dossier.mkdir(parents=True, exist_ok=True)
    with (dossier / "alertes.log").open("a", encoding="utf-8") as f:
        f.write(ligne)
    return ligne


def alerte_echec(context: dict) -> None:
    """on_failure_callback : appelé quand une tâche échoue pour de bon (retries épuisés)."""
    ti = context["task_instance"]
    ecrire_alerte(ti.dag_id, ti.task_id, context["run_id"], ti.try_number, context.get("exception"))


DEFAULT_ARGS = {
    "owner": "m1",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),
    "on_failure_callback": alerte_echec,     # dans default_args : il s'applique à chaque tâche
}
