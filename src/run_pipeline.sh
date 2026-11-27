#!/usr/bin/env bash
# Runs the whole pipeline from the Onyxia vscode-pyspark terminal.
#   bash src/run_pipeline.sh [ingest|ingest-local|spark|verify|all]   (default: all)
#
#   ingest       : bronze ingestion in a Kubernetes Job (k8s/job-ingest-bronze.yaml)
#   ingest-local : same script, run directly in the terminal (fallback)
#   spark        : bronze -> silver (Iceberg) -> gold with PySpark
#   verify       : independent check of the gold table with DuckDB
# Every step can be re-run: outputs are overwritten. Logs go to logs/<step>.log.
set -euo pipefail
cd "$(dirname "$0")/.."

export BUCKET="${BUCKET:-${KUBERNETES_NAMESPACE:?set BUCKET}}"
export ICEBERG_PACKAGE="${ICEBERG_PACKAGE:-org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0}"
STEP="${1:-all}"
mkdir -p logs

banner() { echo "===== $1 | namespace=${KUBERNETES_NAMESPACE:-?} | $(date '+%Y-%m-%d %H:%M:%S %Z') ====="; }

ingest_k8s() {
  banner "ingest (Kubernetes Job)"
  kubectl create configmap ingest-script --from-file=ingest.sh=src/ingest.sh --dry-run=client -o yaml | kubectl apply -f -
  kubectl create configmap s3-config \
    --from-literal=AWS_ENDPOINT_URL="https://${AWS_S3_ENDPOINT}" \
    --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
    --from-literal=BUCKET="$BUCKET" --dry-run=client -o yaml | kubectl apply -f -
  # Onyxia credentials are temporary: the Secret is rebuilt from the current terminal at each run
  kubectl create secret generic s3-credentials \
    --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
    --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
    --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" --dry-run=client -o yaml | kubectl apply -f -
  kubectl delete job ingest-bronze-tgv --ignore-not-found
  kubectl apply -f k8s/job-ingest-bronze.yaml
  kubectl wait --for=condition=complete job/ingest-bronze-tgv --timeout=600s
  kubectl get job,pods -l app=bigdata-project
  kubectl logs job/ingest-bronze-tgv | grep -v '^Date;'
}

ingest_local() {
  banner "ingest (terminal)"
  bash src/ingest.sh | grep -v '^Date;'
}

spark() {
  banner "spark"
  # The vscode-pyspark container is limited to 2 GB and VS Code already uses ~750 MB:
  # a small driver heap and 2 cores avoid the kernel OOM killer (exit 137)
  spark-submit --driver-memory 640m \
    --conf spark.ui.enabled=false \
    --conf "spark.driver.extraJavaOptions=-XX:MaxMetaspaceSize=256m -XX:MaxDirectMemorySize=128m -XX:+UseSerialGC" \
    --packages "$ICEBERG_PACKAGE" src/spark_pipeline.py --master "local[2]"
}

verify() {
  banner "verify (DuckDB)"
  uv run -q --with duckdb python src/verify_duckdb.py
}

run() { "$1" 2>&1 | tee "logs/$2.log"; }

case "$STEP" in
  ingest) run ingest_k8s ingest ;;
  ingest-local) run ingest_local ingest ;;
  spark) run spark spark ;;
  verify) run verify verify ;;
  all) run ingest_k8s ingest && run spark spark && run verify verify ;;
  *) echo "usage: $0 [ingest|ingest-local|spark|verify|all]" >&2; exit 2 ;;
esac
banner "done: $STEP"
