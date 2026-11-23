"""Bronze -> Silver -> Gold with PySpark.

Bronze : raw SNCF CSV on S3 (untouched)
Silver : typed, cleaned, deduplicated rows -> Iceberg table projet.silver.tgv_liaisons (+ quality report)
Gold   : 3 Parquet datasets answering the research question

Usage (Onyxia, vscode-pyspark):
    spark-submit --packages "$ICEBERG_PACKAGE" src/spark_pipeline.py [--no-iceberg] [--master local[*]]

Re-runnable: every output is overwritten (Iceberg: CREATE OR REPLACE).
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(__file__))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import CAUSES, CAUSES_INTERNES, NUMERIC, map_columns, paths  # noqa: E402

MIN_MONTHS = 12  # a liaison must have at least 12 months of data to be ranked
TIMINGS = {}


def timed(name):
    def deco(fn):
        def wrapper(*a, **kw):
            t0 = time.perf_counter()
            out = fn(*a, **kw)
            TIMINGS[name] = round(time.perf_counter() - t0, 3)
            print(f"[timing] {name}: {TIMINGS[name]} s", flush=True)
            return out
        return wrapper
    return deco


def build_session(master, iceberg, p):
    b = (
        SparkSession.builder.appName("tgv-regularite-pipeline")
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")  # small data: avoid 200 tiny tasks
    )
    if os.environ.get("AWS_S3_ENDPOINT") and not os.environ.get("DATA_ROOT"):
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    if iceberg:
        b = (
            b.config("spark.sql.extensions",
                     "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.projet", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.projet.type", "hadoop")
            .config("spark.sql.catalog.projet.warehouse", p["warehouse"])
        )
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ----------------------------------------------------------------------------- bronze
@timed("01_read_bronze")
def read_bronze(spark, p):
    # Everything is read as string: types are enforced explicitly in silver (no inferSchema)
    df = (
        spark.read.option("header", True).option("sep", ";").option("encoding", "UTF-8")
        .option("multiLine", True).option("escape", '"').csv(p["bronze"] + "/*.csv")
    )
    if len(df.columns) < 5:  # the file may be comma separated depending on the export
        df = spark.read.option("header", True).option("multiLine", True).csv(p["bronze"] + "/*.csv")
    mapping = map_columns(df.columns)
    print("[columns] mapping:", json.dumps(mapping, ensure_ascii=False, indent=1))
    df = df.select([F.col(f"`{k}`").alias(v) for k, v in mapping.items()])
    df = df.withColumn("_source_file", F.input_file_name())
    # multiLine CSV is read by a single task: redistribute, then cache because the quality checks
    # below trigger many actions (without cache each one re-reads and re-parses the file from S3)
    df = df.repartition(spark.sparkContext.defaultParallelism).cache()
    n = df.count()
    print(f"[bronze] rows={n}")
    return df, n, mapping


# ----------------------------------------------------------------------------- silver
def norm_station(c):
    """Upper case, no accents, single spaces, unified separators: 'Paris  Lyon ' -> 'PARIS LYON'."""
    c = F.upper(F.trim(c))
    c = F.translate(c, "ÀÂÄÇÉÈÊËÎÏÔÖÙÛÜŸ", "AAACEEEEIIOOUUUY")
    c = F.regexp_replace(c, r"[\s\-_]+", " ")
    c = F.regexp_replace(c, r"\s+", " ")
    return F.trim(c)


def to_number(c):
    # try_cast: Spark 4 runs in ANSI mode, a plain cast fails the job on 'N/A'
    return F.regexp_replace(F.trim(c), ",", ".").try_cast("double")


@timed("02_build_silver")
def build_silver(df, n_bronze):
    """Cleaning rules. Quality counters are computed with a few aggregations (one pass each)
    instead of one count() per rule: on the x100 copy this took silver from 180 s to a few seconds."""
    q = {"rows_bronze": n_bronze}

    # 1. Types (try_cast) and station names
    num = [c for c in NUMERIC if c in df.columns]
    unparsable = F.lit(0)
    for c in num:
        unparsable = unparsable + F.when(
            F.col(c).isNotNull() & (F.trim(F.col(c)) != "") & to_number(F.col(c)).isNull(), 1
        ).otherwise(0)
    m = F.trim(F.col("mois"))
    df = df.select(
        *[to_number(F.col(c)).alias(c) if c in num else F.col(c) for c in df.columns if c != "mois"],
        F.coalesce(F.to_date(m, "yyyy-MM"), F.to_date(m, "yyyy-MM-dd"),
                   F.to_date(F.substring(m, 1, 7), "yyyy-MM")).alias("mois"),
        (unparsable > 0).alias("_unparsable"),
        F.col("gare_depart").alias("_gd_raw"), F.col("gare_arrivee").alias("_ga_raw"),
    )
    df = df.withColumn("gare_depart", norm_station(F.col("gare_depart"))) \
           .withColumn("gare_arrivee", norm_station(F.col("gare_arrivee")))
    if "service" in df.columns:
        df = df.withColumn("service", F.initcap(F.trim(F.col("service"))))
    else:
        df = df.withColumn("service", F.lit(None).cast("string"))
    key_null = F.col("mois").isNull() | F.coalesce(F.col("gare_depart"), F.lit("")).eqNullSafe("") \
        | F.coalesce(F.col("gare_arrivee"), F.lit("")).eqNullSafe("")
    df = df.withColumn("_key_null", key_null).cache()

    a = df.agg(
        F.sum(F.col("_unparsable").cast("int")).alias("u"),
        F.sum(F.col("_key_null").cast("int")).alias("k"),
        F.countDistinct("_gd_raw", "_ga_raw").alias("lr"),
    ).first()
    st = df.select(F.col("_gd_raw").alias("r"), F.col("gare_depart").alias("n")) \
        .union(df.select("_ga_raw", "gare_arrivee")) \
        .agg(F.countDistinct("r").alias("r"), F.countDistinct("n").alias("n")).first()
    q.update(rows_with_unparsable_number=a["u"], distinct_stations_raw=st["r"],
             distinct_stations_normalised=st["n"], distinct_liaisons_raw=a["lr"],
             rows_null_key_dropped=a["k"])
    df = df.where(~F.col("_key_null")).drop("_unparsable", "_key_null", "_gd_raw", "_ga_raw")

    # 2. Duplicates: exact duplicates, then several rows for the same (month, liaison)
    value_cols = [c for c in df.columns if c != "_source_file"]
    w_exact = Window.partitionBy(*value_cols).orderBy("_source_file")
    df = df.withColumn("_exact_rn", F.row_number().over(w_exact))
    df = df.withColumn("_dup", F.when(F.col("_exact_rn") > 1, "exact_duplicates_dropped"))
    df = df.withColumn("_key_rn", F.row_number().over(
        Window.partitionBy("mois", "gare_depart", "gare_arrivee", F.col("_dup").isNull())
        .orderBy(F.col("nb_prevus").desc_nulls_last(), F.col("nb_retard_arrivee").asc_nulls_last())))

    # 3. Consistency rules: the first failing rule gives the reject reason of a row
    df = df.withColumn("nb_annules", F.coalesce(F.col("nb_annules"), F.lit(0.0)))
    df = df.withColumn("nb_circules", F.col("nb_prevus") - F.col("nb_annules"))
    neg = (F.col("nb_prevus") < 0) | (F.col("nb_annules") < 0) | (F.col("nb_retard_arrivee") < 0)
    reason = (
        F.when(F.col("_dup").isNotNull(), F.col("_dup"))
        .when(F.col("_key_rn") > 1, "key_duplicates_dropped")
        .when(neg, "rows_negative_count_dropped")
        .when(F.col("nb_circules").isNull() | (F.col("nb_circules") <= 0), "rows_no_train_run_dropped")
        .when(F.col("nb_retard_arrivee").isNull(), "rows_null_late_arrivals_dropped")
        .when(F.col("nb_retard_arrivee") > F.col("nb_circules"), "rows_late_gt_run_dropped")
    )
    df = df.withColumn("_reject", reason)

    # 4. Cause percentages: must sum to ~100 when there are late trains; renormalised to 100
    s = sum(F.coalesce(F.col(c), F.lit(0.0)) for c in CAUSES)
    df = df.withColumn("pct_causes_somme", s)
    for c in CAUSES:
        df = df.withColumn(
            c, F.when(F.col("pct_causes_somme") > 0, F.coalesce(F.col(c), F.lit(0.0)) * 100 / F.col("pct_causes_somme"))
        )
    df = df.withColumn("causes_ok", F.col("pct_causes_somme") > 0).cache()

    kept = F.col("_reject").isNull()
    has_late = F.col("nb_retard_arrivee") > 0
    flags = {
        "rows_causes_all_null": kept & has_late & (F.col("pct_causes_somme") == 0),
        "rows_causes_sum_not_100": kept & has_late & (F.col("pct_causes_somme") > 0)
        & (F.abs(F.col("pct_causes_somme") - 100) > 1),
    }
    if "nb_retard_15" in df.columns:
        flags["rows_late15_gt_late_flagged"] = kept & (F.col("nb_retard_15") > F.col("nb_retard_arrivee"))
    r = df.agg(*[F.sum(e.cast("int")).alias(k) for k, e in flags.items()]).first().asDict()
    q.update({k: int(v or 0) for k, v in r.items()})
    for row in df.groupBy("_reject").count().collect():
        if row["_reject"]:
            q[row["_reject"]] = row["count"]
    for k in ["exact_duplicates_dropped", "key_duplicates_dropped", "rows_negative_count_dropped",
              "rows_no_train_run_dropped", "rows_null_late_arrivals_dropped", "rows_late_gt_run_dropped"]:
        q.setdefault(k, 0)
    df = df.where(kept)

    # 5. Derived columns
    df = (
        df.withColumn("annee", F.year("mois"))
        .withColumn("liaison", F.concat_ws(" -> ", "gare_depart", "gare_arrivee"))
        .withColumn("taux_regularite", F.round(1 - F.col("nb_retard_arrivee") / F.col("nb_circules"), 6))
        .withColumn("taux_annulation", F.round(F.col("nb_annules") / F.col("nb_prevus"), 6))
    )
    keep = ["mois", "annee", "service", "gare_depart", "gare_arrivee", "liaison", "duree_moyenne",
            "nb_prevus", "nb_annules", "nb_circules", "nb_retard_depart", "nb_retard_arrivee",
            "nb_retard_15", "nb_retard_30", "nb_retard_60", "retard_moy_retard_arrivee",
            "retard_moy_tous_arrivee", *CAUSES, "pct_causes_somme", "causes_ok",
            "taux_regularite", "taux_annulation", "_source_file"]
    df = df.select([c for c in keep if c in df.columns]).cache()
    a = df.agg(F.count("*").alias("n"), F.countDistinct("liaison").alias("l"),
               F.min("mois").alias("a"), F.max("mois").alias("b")).first()
    q.update(rows_silver=a["n"], distinct_liaisons_silver=a["l"], period=[str(a["a"]), str(a["b"])])
    return df, q


@timed("03_write_silver")
def write_silver(spark, df, p, iceberg):
    if iceberg:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS projet.silver")
        df.writeTo("projet.silver.tgv_liaisons").partitionedBy(F.col("annee")).createOrReplace()
        print("[silver] Iceberg table projet.silver.tgv_liaisons written")
        return spark.table("projet.silver.tgv_liaisons")
    df.write.mode("overwrite").partitionBy("annee").parquet(p["silver_parquet"])
    print(f"[silver] Parquet written to {p['silver_parquet']}")
    return spark.read.parquet(p["silver_parquet"])


# ----------------------------------------------------------------------------- gold
@timed("04_build_gold")
def build_gold(spark, silver, p):
    silver.createOrReplaceTempView("silver")

    # G1. Ranking of liaisons on the whole period (weighted regularity = 1 - sum(late)/sum(run))
    g1 = spark.sql(f"""
        SELECT gare_depart, gare_arrivee, liaison,
               COUNT(*)                                   AS nb_mois,
               CAST(SUM(nb_circules) AS BIGINT)           AS trains_circules,
               CAST(SUM(nb_retard_arrivee) AS BIGINT)     AS trains_retard_arrivee,
               ROUND(1 - SUM(nb_retard_arrivee) / SUM(nb_circules), 4) AS taux_regularite,
               ROUND(SUM(nb_annules) / SUM(nb_prevus), 4) AS taux_annulation
        FROM silver
        GROUP BY gare_depart, gare_arrivee, liaison
        HAVING COUNT(*) >= {MIN_MONTHS}
    """)
    g1 = g1.withColumn("rang_pire", F.dense_rank().over(Window.orderBy(F.col("taux_regularite").asc())))
    g1 = g1.orderBy("rang_pire", "liaison")

    # G2. Share of each cause per year, weighted by the number of late trains
    causes_sql = ",\n".join(
        f"ROUND(SUM({c} * nb_retard_arrivee) / SUM(nb_retard_arrivee), 2) AS {c}" for c in CAUSES
    )
    internes = " + ".join(f"SUM({c} * nb_retard_arrivee)" for c in CAUSES_INTERNES)
    g2 = spark.sql(f"""
        SELECT annee,
               CAST(SUM(nb_retard_arrivee) AS BIGINT) AS trains_retard_arrivee,
               {causes_sql},
               ROUND(({internes}) / SUM(nb_retard_arrivee), 2) AS pct_causes_internes_sncf_voyageurs
        FROM silver
        WHERE causes_ok AND nb_retard_arrivee > 0
        GROUP BY annee
        ORDER BY annee
    """)

    # G3. Regularity per year and liaison (for trends) + evolution vs first year
    g3 = spark.sql("""
        SELECT annee, liaison,
               CAST(SUM(nb_circules) AS BIGINT)       AS trains_circules,
               CAST(SUM(nb_retard_arrivee) AS BIGINT) AS trains_retard_arrivee,
               ROUND(1 - SUM(nb_retard_arrivee) / SUM(nb_circules), 4) AS taux_regularite
        FROM silver
        GROUP BY annee, liaison
    """)
    outputs = {"regularite_par_liaison": g1, "causes_par_annee": g2, "regularite_liaison_annee": g3}
    for name, df in outputs.items():
        df.coalesce(1).write.mode("overwrite").parquet(f"{p['gold']}/{name}")
        print(f"[gold] {name}: {df.count()} rows -> {p['gold']}/{name}")
    return outputs


def write_json(spark, obj, uri):
    """Write a small JSON document through Spark so that it works on s3a:// and local paths."""
    spark.createDataFrame([(json.dumps(obj, ensure_ascii=False, indent=2),)], ["value"]) \
        .coalesce(1).write.mode("overwrite").text(uri)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--master", default=os.environ.get("SPARK_MASTER", "local[*]"))
    ap.add_argument("--no-iceberg", action="store_true", help="silver as plain Parquet instead of Iceberg")
    args = ap.parse_args()
    iceberg = not args.no_iceberg
    p = paths("s3a")
    t0 = time.perf_counter()
    spark = build_session(args.master, iceberg, p)
    print(f"[env] spark={spark.version} master={args.master} iceberg={iceberg} root={p['bronze']}")

    bronze, n, mapping = read_bronze(spark, p)
    silver_df, quality = build_silver(bronze, n)
    silver = write_silver(spark, silver_df, p, iceberg)
    gold = build_gold(spark, silver, p)

    print("\n[quality]", json.dumps(quality, indent=1))
    print("\n[result] 10 least punctual liaisons:")
    gold["regularite_par_liaison"].show(10, truncate=False)
    print("[result] causes per year (% of late trains):")
    gold["causes_par_annee"].show(truncate=False)

    TIMINGS["total"] = round(time.perf_counter() - t0, 3)
    run = {"run_at_utc": datetime.now(timezone.utc).isoformat(), "spark_version": spark.version,
           "master": args.master, "iceberg": iceberg, "timings_s": TIMINGS}
    write_json(spark, {"quality": quality, "column_mapping": mapping, "run": run}, p["quality"])
    write_json(spark, run, f"{p['metrics']}/spark_{args.master.replace('[', '').replace(']', '').replace('*', 'all')}")
    print("[timings]", TIMINGS)
    spark.stop()


if __name__ == "__main__":
    main()
