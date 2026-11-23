"""Shared configuration and column normalisation for the TGV regularity pipeline.

Paths:
- On Onyxia, the bucket is read from $BUCKET (default: $KUBERNETES_NAMESPACE, i.e. user-<username>).
- Without a bucket (local test), set DATA_ROOT to a local directory.
"""

import os
import re
import unicodedata

PREFIX = os.environ.get("PROJECT_PREFIX", "tgv")


def bucket():
    return os.environ.get("BUCKET") or os.environ.get("KUBERNETES_NAMESPACE")


def base_uri(scheme="s3a"):
    """Root of the project data: s3a://<bucket>/tgv (Spark), s3://<bucket>/tgv (DuckDB) or a local dir."""
    local = os.environ.get("DATA_ROOT")
    if local:
        return os.path.abspath(local)
    b = bucket()
    if not b:
        raise SystemExit("Set BUCKET (or KUBERNETES_NAMESPACE) or DATA_ROOT")
    return f"{scheme}://{b}/{PREFIX}"


def paths(scheme="s3a"):
    root = base_uri(scheme)
    return {
        "bronze": f"{root}/bronze/regularite_tgv_liaisons",
        "silver_parquet": f"{root}/silver/tgv_liaisons_parquet",
        "quality": f"{root}/silver/_quality",
        "gold": f"{root}/gold",
        "warehouse": f"{root}/warehouse",
        "metrics": f"{root}/metrics",
    }


# --------------------------------------------------------------------------------------
# Column normalisation. The SNCF export has changed its headers over time (French labels
# such as "Gare de départ" or technical names such as "gare_depart"). Headers are turned
# into ASCII slugs, then matched against ordered rules. The first matching rule wins.
# --------------------------------------------------------------------------------------


def slugify(name: str) -> str:
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    s = re.sub(r"[^a-z0-9]+", "_", s.lower()).strip("_")
    return s


def _has(s, *words):
    return all(w in s for w in words)


def _is_count(s):
    return s.startswith(("nombre", "nb_", "nb")) and not s.startswith("nbr_cause")


RULES = [
    # (canonical name, predicate on slug)
    ("commentaire", lambda s: "comment" in s),
    ("mois", lambda s: s in ("date", "mois", "periode", "month")),
    ("annee_src", lambda s: s in ("annee", "year")),
    ("service", lambda s: s == "service" or s == "sevice"),
    ("gare_depart", lambda s: _has(s, "gare") and "depart" in s and "retard" not in s),
    ("gare_arrivee", lambda s: _has(s, "gare") and "arrivee" in s and "retard" not in s),
    ("duree_moyenne", lambda s: "duree" in s),
    ("nb_prevus", lambda s: "prevu" in s),
    ("nb_annules", lambda s: "annul" in s and _is_count(s)),
    # Cause percentages (the counts per cause, present in some versions, are ignored)
    ("pct_externe", lambda s: "extern" in s and not _is_count(s)),
    ("pct_infra", lambda s: "infra" in s and not _is_count(s)),
    ("pct_trafic", lambda s: "trafic" in s and not _is_count(s)),
    ("pct_materiel", lambda s: "materiel_roulant" in s and not _is_count(s)),
    ("pct_gare", lambda s: ("gestion_en_gare" in s or "gestion_gare" in s) and not _is_count(s)),
    ("pct_voyageurs", lambda s: "voyageur" in s and not _is_count(s)),
    ("_ignored_cause_count", lambda s: any(k in s for k in ("extern", "infra", "trafic", "materiel", "voyageur", "gestion_en_gare"))),
    # Delays
    ("retard_moy_tous_depart", lambda s: _has(s, "retard_moyen", "tous", "depart")),
    ("retard_moy_retard_depart", lambda s: _has(s, "retard_moyen", "depart")),
    ("retard_moy_tous_arrivee", lambda s: _has(s, "retard_moyen", "tous", "arrivee")),
    ("retard_moy_retard_15", lambda s: _has(s, "retard_moyen") and "15" in s),
    ("retard_moy_retard_arrivee", lambda s: _has(s, "retard_moyen", "arrivee")),
    ("nb_retard_15", lambda s: "retard" in s and re.search(r"(^|_)15", s) and _is_count(s)),
    ("nb_retard_30", lambda s: "retard" in s and re.search(r"(^|_)30", s) and _is_count(s)),
    ("nb_retard_60", lambda s: "retard" in s and re.search(r"(^|_)60", s) and _is_count(s)),
    ("nb_retard_depart", lambda s: _has(s, "retard", "depart") and _is_count(s)),
    ("nb_retard_arrivee", lambda s: _has(s, "retard", "arrivee") and _is_count(s)),
]

REQUIRED = ["mois", "gare_depart", "gare_arrivee", "nb_prevus", "nb_annules", "nb_retard_arrivee",
            "pct_externe", "pct_infra", "pct_trafic", "pct_materiel", "pct_gare", "pct_voyageurs"]

NUMERIC = ["duree_moyenne", "nb_prevus", "nb_annules", "nb_retard_depart", "retard_moy_retard_depart",
           "retard_moy_tous_depart", "nb_retard_arrivee", "retard_moy_retard_arrivee",
           "retard_moy_tous_arrivee", "nb_retard_15", "retard_moy_retard_15", "nb_retard_30",
           "nb_retard_60", "pct_externe", "pct_infra", "pct_trafic", "pct_materiel", "pct_gare",
           "pct_voyageurs"]

CAUSES = ["pct_externe", "pct_infra", "pct_trafic", "pct_materiel", "pct_gare", "pct_voyageurs"]
# Causes attributed to SNCF Voyageurs itself vs. outside it (infrastructure = SNCF Réseau)
CAUSES_INTERNES = ["pct_materiel", "pct_gare", "pct_voyageurs"]


CANONICAL = {name for name, _ in RULES if not name.startswith("_")}


def map_columns(headers):
    """Return {original_header: canonical_name}. Unknown headers keep their slug."""
    mapping, used = {}, set()
    for h in headers:
        s = slugify(h)
        target = s
        if s not in CANONICAL:
            for name, pred in RULES:
                if pred(s):
                    target = name
                    break
        if target in used or target == "_ignored_cause_count" or target == "commentaire":
            # keep a unique, explicit name for duplicates / ignored columns
            target = f"_{s}"
        used.add(target)
        mapping[h] = target
    missing = [c for c in REQUIRED if c not in used]
    if missing:
        raise SystemExit(
            "Required columns not found: %s\nHeaders seen: %s\nAdapt RULES in src/common.py"
            % (missing, list(headers))
        )
    return mapping
