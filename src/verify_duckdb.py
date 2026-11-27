"""Independent check of the Spark gold table with DuckDB.

Recomputes the regularity of each liaison directly from the raw bronze CSV on S3, with
plain SQL (no Spark, no shared code with src/common.py), then compares it with
gold/regularite_par_liaison written by Spark.

Usage (Onyxia): uv run --with duckdb python src/verify_duckdb.py
"""

import os
import sys

import duckdb

bucket = os.environ.get("BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
root = f"s3://{bucket}/{os.environ.get('PROJECT_PREFIX', 'tgv')}"

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(
    "CREATE SECRET s3 (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, ENDPOINT ?, "
    "URL_STYLE 'path', REGION 'us-east-1')",
    [os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
     os.environ.get("AWS_SESSION_TOKEN", ""), os.environ["AWS_S3_ENDPOINT"]],
)

# 1. Raw CSV, every column as text
con.execute(f"""
CREATE TABLE raw AS
SELECT * FROM read_csv('{root}/bronze/regularite_tgv_liaisons/*.csv',
                       delim=';', header=true, all_varchar=true)
""")

# 2. Same business rules as the pipeline, written again in SQL
con.execute("""
CREATE TABLE clean AS
WITH typed AS (
    SELECT
        left(trim("Date"), 7) AS mois,
        trim(regexp_replace(upper(strip_accents(trim("Gare de départ"))), '[\\s_-]+', ' ', 'g')) AS gare_depart,
        trim(regexp_replace(upper(strip_accents(trim("Gare d'arrivée"))), '[\\s_-]+', ' ', 'g')) AS gare_arrivee,
        try_cast(replace("Nombre de circulations prévues", ',', '.') AS DOUBLE) AS prevus,
        coalesce(try_cast(replace("Nombre de trains annulés", ',', '.') AS DOUBLE), 0) AS annules,
        try_cast(replace("Nombre de trains en retard à l'arrivée", ',', '.') AS DOUBLE) AS retard
    FROM raw
),
dedup AS (  -- one row per (month, liaison): keep the one with the most planned trains
    SELECT *, row_number() OVER (PARTITION BY mois, gare_depart, gare_arrivee
                                 ORDER BY prevus DESC NULLS LAST, retard ASC NULLS LAST) AS rn
    FROM typed
    WHERE mois IS NOT NULL AND gare_depart <> '' AND gare_arrivee <> ''
)
SELECT mois, gare_depart, gare_arrivee, prevus, annules, retard, prevus - annules AS circules
FROM dedup
WHERE rn = 1
  AND prevus >= 0 AND annules >= 0 AND retard >= 0
  AND prevus - annules > 0
  AND retard <= prevus - annules
""")

# 3. Regularity per liaison (at least 12 months), compared with the Spark gold table
diff = con.execute(f"""
WITH duck AS (
    SELECT gare_depart || ' -> ' || gare_arrivee AS liaison,
           count(*) AS nb_mois,
           1 - sum(retard) / sum(circules) AS taux_duckdb
    FROM clean
    GROUP BY ALL
    HAVING count(*) >= 12
),
spark AS (
    SELECT liaison, nb_mois, taux_regularite AS taux_spark
    FROM read_parquet('{root}/gold/regularite_par_liaison/*.parquet')
)
SELECT coalesce(d.liaison, s.liaison) AS liaison, s.nb_mois AS mois_spark, d.nb_mois AS mois_duckdb,
       s.taux_spark, round(d.taux_duckdb, 4) AS taux_duckdb,
       abs(s.taux_spark - round(d.taux_duckdb, 4)) AS ecart
FROM duck d FULL OUTER JOIN spark s USING (liaison)
ORDER BY taux_spark NULLS FIRST
""").df()

n_raw = con.execute("SELECT count(*) FROM raw").fetchone()[0]
n_clean = con.execute("SELECT count(*) FROM clean").fetchone()[0]
missing = diff[diff["taux_spark"].isna() | diff["taux_duckdb"].isna()]
mismatch = diff[diff["ecart"] > 0.0001]

print(f"[duckdb] raw rows={n_raw} clean rows={n_clean} liaisons={len(diff)}")
print("[duckdb] 5 least punctual liaisons, Spark vs DuckDB:")
print(diff.head(5).to_string(index=False))
print(f"[duckdb] liaisons only on one side: {len(missing)}")
print(f"[duckdb] liaisons with a gap > 0.0001: {len(mismatch)}")
if len(missing) or len(mismatch):
    print(missing.to_string(index=False))
    print(mismatch.to_string(index=False))
    sys.exit(1)
print("[duckdb] OK: Spark gold matches the independent DuckDB computation")
