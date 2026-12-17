# Runbook – « le DAG a échoué cette nuit, que faire ? »

**1. Où regarder (2 minutes)**
- `airflow/data/alertes.log` : une ligne par tâche en échec définitif (heure, DAG, tâche, run, tentative, exception). Dernière ligne = point de départ.
- Interface (http://localhost:8080) → DAG → vue **Grid** : la première case rouge est la cause ; les cases orange `upstream_failed` en aval sont des victimes, pas des causes.
- Clic sur la case rouge → **Logs** : l'exception est en bas ; les `up_for_retry` au-dessus montrent les essais précédents.
- `docker compose ps` (Airflow) puis `docker ps` : Oracle (`oracle-free`) et PostgreSQL (`m1-postgres`) tournent-ils ?

**2. Quelle cause ?**
| Ce qu'on voit | Cause probable | Action |
| --- | --- | --- |
| `oracle_disponible` rouge (timeout) | Oracle arrêté ou injoignable | `docker start oracle-free`, attendre 1 min |
| `extraire` : « Panne simulée » | Variable `simulate_failure = true` | la remettre à `false` |
| `extraire` : `ConnectionError`, `psycopg2.OperationalError` | réseau coupé, `m1-postgres` arrêté | `docker start m1-postgres`, vérifier le réseau |
| `extraire` : `PermanentError` HTTP 4xx | paramètre ou URL invalide : **nos** données/code | corriger le code ou la Variable `meteo_config`, ne pas relancer en boucle |
| `charger_staging` : `ORA-…` autre que `ORA-00001` | droits, table manquante, migration non appliquée | vérifier les migrations 000 à 010 |
| `valider` rejette beaucoup | la source a changé de format | `python -m ingest.quality_report meteo`, regarder la dead-letter queue |

**3. Comment relancer**
1. Corriger la cause **d'abord**. Relancer sans corriger consomme des retries pour rien.
2. Dans la Grid, cliquer la **tâche rouge** (pas le run entier) → **Clear task** en cochant *Downstream* : le run reprend avec le **même intervalle logique** ; l'aval repart tout seul.
3. Vérifier : `rapport` vert, compteurs plausibles (`inseres` + `doublons` = 72 pour 3 lieux × 24 h), puis `python -m transform.compteurs`.
4. Plusieurs jours manqués : `airflow backfill create --dag-id pipeline_meteo --from-date <premier jour> --to-date <dernier jour>`. Relançable sans doublon.

**4. Quand ne PAS relancer**
- Tant que la cause n'est pas corrigée (voir 3.1).
- Si le run est encore `running` ou `up_for_retry` : Airflow réessaie déjà, ne pas empiler un second Clear.
- Si l'erreur est un 4xx définitif ou une erreur de validation : relancer donnera la même erreur.
- Si un `MERGE` a échoué à mi-chemin sur integration/mart : vérifier d'abord les compteurs ; le MERGE étant idempotent le Clear est sûr, mais on ne bricole pas les tables à la main.
- Ne jamais « Mark success » pour faire passer un run au vert : l'aval croirait que les données sont là.
