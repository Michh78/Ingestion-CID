"""Compteurs pour prouver un backfill : lignes par jour en integration et en mart.

Lancer :  python -m transform.compteurs            (avant / après le backfill, puis après la relance)
"""
from transform.run import connect_as

SQL_INTEGRATION = """
SELECT TO_CHAR(CAST(observed_at AT TIME ZONE 'UTC' AS DATE), 'YYYY-MM-DD') AS jour, COUNT(*)
FROM meteo GROUP BY CAST(observed_at AT TIME ZONE 'UTC' AS DATE) ORDER BY 1
"""
SQL_MART = "SELECT TO_CHAR(jour, 'YYYY-MM-DD'), COUNT(*) FROM temperature_jour GROUP BY jour ORDER BY 1"


def main():
    for schema, table, sql in [("integration", "meteo", SQL_INTEGRATION), ("mart", "temperature_jour", SQL_MART)]:
        with connect_as(schema) as conn, conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            print(f"{schema}.{table} : {cur.fetchone()[0]} lignes")
            cur.execute(sql)
            for jour, n in cur:
                print(f"  {jour}  {n}")


if __name__ == "__main__":
    main()
