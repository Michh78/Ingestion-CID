"""pipeline_meteo : Open-Meteo -> staging -> integration -> mart, une fois par jour.

    oracle_disponible -> extraire (x lieux) -> valider (x lieux) -> charger_staging -> y_a_t_il_des_donnees ?
        oui -> transformer_integration -> construire_mart -> rapport
        non -> rien_a_charger ---------------------------> rapport

Ce fichier dit QUAND et DANS QUEL ORDRE. Le travail est dans ingest/ et transform/ ; chaque tâche appelle une fonction
en lui passant data_interval_start / data_interval_end. Rien n'est calculé ici à partir de l'heure courante.
"""
import logging
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from ingest.orchestration import DEFAULT_ARGS

log = logging.getLogger(__name__)
TRANSFORM_DIR = "/opt/airflow/m1-ingestion/transform"


@dag(
    dag_id="pipeline_meteo",
    description="Open-Meteo -> staging -> integration -> mart, intervalle quotidien [J, J+1) UTC",
    # @daily, mais avec de vrais intervalles [J 00:00, J+1 00:00) : data_interval_start != data_interval_end
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),   # date fixe, jamais l heure courante
    catchup=False,                                         # les jours manqués se rejouent par backfill explicite
    max_active_runs=1,                                     # deux runs en parallèle = deux MERGE concurrents
    dagrun_timeout=timedelta(hours=1),
    default_args=DEFAULT_ARGS,
    tags=["m1", "tp4", "meteo"],
)
def pipeline_meteo():

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule")
    def oracle_disponible() -> bool:
        from ingest.db import ping
        return ping()

    @task
    def lieux() -> list[dict]:
        from ingest.pipeline_meteo import lieux_from_config
        return lieux_from_config(Variable.get("meteo_config", deserialize_json=True))

    @task
    def extraire(lieu: dict, **context) -> str:
        from ingest.pipeline_meteo import extract_meteo
        if Variable.get("simulate_failure", default="false").lower() == "true":
            raise RuntimeError("Panne simulée (Variable simulate_failure=true)")
        return extract_meteo(lieu, context["data_interval_start"], context["data_interval_end"])

    @task
    def valider(raw_path: str) -> dict:
        from ingest.pipeline_meteo import validate_meteo
        return validate_meteo(raw_path)

    @task
    def charger_staging(resultats: list[dict], **context) -> dict:
        from ingest.pipeline_meteo import load_meteo_staging
        return load_meteo_staging(resultats, context["run_id"])

    @task.branch
    def y_a_t_il_des_donnees(total: dict) -> str:
        return "transformer_integration" if total["inseres"] > 0 else "rien_a_charger"

    @task
    def transformer_integration() -> int:
        from transform.run import run
        return run("integration", f"{TRANSFORM_DIR}/integration_meteo.sql")

    @task
    def construire_mart() -> int:
        from transform.run import run
        return run("mart", f"{TRANSFORM_DIR}/mart_temperature_jour.sql")

    rien_a_charger = EmptyOperator(task_id="rien_a_charger")

    @task(trigger_rule="none_failed_min_one_success")   # une des deux branches est « skipped » : all_success échouerait
    def rapport(total: dict, **context):
        log.info("run %s, intervalle [%s, %s) : %s", context["run_id"],
                 context["data_interval_start"], context["data_interval_end"], total)

    ok = oracle_disponible()
    bruts = extraire.expand(lieu=lieux())            # une tâche par lieu, décidée à l'exécution
    valides = valider.expand(raw_path=bruts)
    total = charger_staging(valides)
    choix = y_a_t_il_des_donnees(total)
    integ, mart = transformer_integration(), construire_mart()
    fin = rapport(total)

    ok >> bruts
    choix >> [integ, rien_a_charger]
    integ >> mart >> fin
    rien_a_charger >> fin


pipeline_meteo()
