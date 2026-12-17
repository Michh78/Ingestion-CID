"""pipeline_commandes : PostgreSQL shop.commandes -> staging.commandes_raw, une fois par jour.

    oracle_disponible -> extraire (updated_at dans [J, J+1)) -> charger_staging -> y_a_t_il_des_donnees ?
        oui -> rapport     non -> rien_a_charger

Pas de transformation integration/mart pour cette source cette séance (pas de modification de m1-db).
Une commande modifiée plusieurs jours de suite donne une ligne de staging par version (hash du contenu).
"""
import logging
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from ingest.orchestration import DEFAULT_ARGS

log = logging.getLogger(__name__)


@dag(
    dag_id="pipeline_commandes",
    description="PostgreSQL shop.commandes -> staging, par intervalle de updated_at",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=DEFAULT_ARGS,
    tags=["m1", "tp4", "commandes"],
)
def pipeline_commandes():

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        from ingest.db import ping
        return ping()

    @task
    def extraire(**context) -> str:
        from ingest.pipeline_commandes import extract_commandes
        if Variable.get("simulate_failure", default="false").lower() == "true":
            raise RuntimeError("Panne simulée (Variable simulate_failure=true)")
        return extract_commandes(context["data_interval_start"], context["data_interval_end"])

    @task
    def charger_staging(raw_path: str, **context) -> dict:
        from ingest.pipeline_commandes import load_commandes_staging
        return load_commandes_staging(raw_path, context["run_id"])

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        return "rapport" if total["inseres"] > 0 else "rien_a_charger"

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task
    def rapport(total: dict, **context):
        log.info("run %s, intervalle [%s, %s) : %s", context["run_id"],
                 context["data_interval_start"], context["data_interval_end"], total)

    ok = oracle_disponible()
    brut = extraire()
    total = charger_staging(brut)
    choix = y_a_t_il_des_donnees(total)

    ok >> brut
    choix >> [rapport(total), rien_a_charger]


pipeline_commandes()
