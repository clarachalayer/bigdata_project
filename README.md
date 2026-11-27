# Régularité des TGV par liaison

**Auteurs** : CHALAYER Clara, GERIN Paul

**Prérequis** : un service Onyxia `vscode-pyspark` (Spark 4.1, `aws`, `kubectl`, `uv` déjà installés) et son bucket S3 personnel. Le reste est téléchargé au lancement : runtime Iceberg (`org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0`) via `--packages`, DuckDB via `uv`, image `amazon/aws-cli` pour le Job.

**Dataset** : *Régularité mensuelle TGV par liaisons* (SNCF Voyageurs / AQST), <https://www.data.gouv.fr/api/1/datasets/r/91fe399d-cafa-4e72-8ba3-56d8717fdad4>, licence ODbL 1.0, téléchargé le 2026-11-27, 2 909 439 octets (15 425 lignes, janvier 2018 à septembre 2026).

**Problématique** : quelles liaisons TGV sont les moins ponctuelles sur la période, et quelles causes expliquent les retards à l'arrivée ? La part des retards imputables à SNCF Voyageurs elle-même (matériel, gestion en gare, voyageurs) évolue-t-elle d'une année sur l'autre ?

**Chemins S3** (`<bucket>` = `user-<identifiant onyxia>`)

| Couche | Chemin |
|---|---|
| Bronze (brut) | `s3://<bucket>/tgv/bronze/regularite_tgv_liaisons/` et `tgv/bronze/_manifest/` |
| Silver (Iceberg) | `s3://<bucket>/tgv/warehouse/silver/tgv_liaisons/` (table `projet.silver.tgv_liaisons`) |
| Rapport qualité | `s3://<bucket>/tgv/silver/_quality/` |
| Gold (Parquet) | `s3://<bucket>/tgv/gold/{regularite_par_liaison, causes_par_annee, regularite_liaison_annee}/` |
| Mesures | `s3://<bucket>/tgv/metrics/` |

**Reproduction** (terminal du service `vscode-pyspark`)

```bash
git clone https://github.com/clarachalayer/bigdata_project && cd bigdata_project
aws s3 ls "s3://$KUBERNETES_NAMESPACE/" --endpoint-url "https://$AWS_S3_ENDPOINT"   # vérifie les identifiants S3
bash src/run_pipeline.sh all       # ingestion (Job K8s) -> Spark -> vérification DuckDB
```

Chaque étape se relance seule : `bash src/run_pipeline.sh ingest | ingest-local | spark | verify`. Les sorties sont écrasées à chaque exécution (`CREATE OR REPLACE` pour Iceberg, la même clé S3 pour une même date), et les logs vont dans `logs/<étape>.log`.

- **Identifiants S3 expirés** (`InvalidAccessKeyId`) : les identifiants Onyxia sont temporaires. Copier le script « AWS CLI / shared profile » depuis *Stockage de données > profil S3*, le coller dans le terminal, puis lancer `for v in aws_access_key_id aws_secret_access_key aws_session_token; do export ${v^^}="$(aws configure get $v)"; done`.
- **Job Kubernetes bloqué** (image non téléchargeable) : `bash src/run_pipeline.sh ingest-local` lance le même script directement dans le terminal.
- **Spark tué (code 137)** : le conteneur est limité à 2 Go. `run_pipeline.sh` lance déjà Spark avec `--driver-memory 640m` et `local[2]` ; il faut fermer les autres programmes du service (notebooks, autres terminaux Spark).
- **Rafraîchissement mensuel** (optionnel) : `kubectl apply -f k8s/cronjob-ingest-bronze.yaml`, puis lever la suspension (`suspend: false`).

Les preuves d'exécution sont dans `evidence/`.
