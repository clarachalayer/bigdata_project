#!/usr/bin/env bash
# Bronze ingestion: download the SNCF CSV and store it, unchanged, on S3.
#   s3://$BUCKET/tgv/bronze/regularite_tgv_liaisons/regularite_tgv_liaisons_<YYYY-MM-DD>.csv
# The download date, source URL, sha256 and size are stored as S3 object metadata and in a
# manifest next to the file. Re-running the same day overwrites the same key (idempotent).
#
# Runs either from the Onyxia terminal (bash src/ingest.sh) or inside the Kubernetes Job (k8s/).
set -euo pipefail

SOURCE_URL="${SOURCE_URL:-https://www.data.gouv.fr/api/1/datasets/r/91fe399d-cafa-4e72-8ba3-56d8717fdad4}"
BUCKET="${BUCKET:-${KUBERNETES_NAMESPACE:?set BUCKET}}"
PREFIX="${PROJECT_PREFIX:-tgv}"
DAY="${INGEST_DATE:-$(date -u +%F)}"
ENDPOINT="${AWS_ENDPOINT_URL:-https://${AWS_S3_ENDPOINT:?set AWS_S3_ENDPOINT or AWS_ENDPOINT_URL}}"
KEY="$PREFIX/bronze/regularite_tgv_liaisons/regularite_tgv_liaisons_${DAY}.csv"
TMP="$(mktemp -d)"
FILE="$TMP/regularite_tgv_liaisons.csv"

echo "[ingest] $(date -u +%FT%TZ) downloading $SOURCE_URL"
curl -fsSL --retry 3 -o "$FILE" "$SOURCE_URL"

SIZE=$(wc -c <"$FILE")
LINES=$(wc -l <"$FILE")
SHA=$(sha256sum "$FILE" | cut -d' ' -f1)
echo "[ingest] size=${SIZE} bytes lines=${LINES} sha256=${SHA}"
head -c 600 "$FILE"; echo

# Project constraint: raw data between 1 MB and 5 MB
if [ "$SIZE" -lt 1000000 ] || [ "$SIZE" -gt 5000000 ]; then
  echo "[ingest] ERROR: size ${SIZE} outside [1 MB, 5 MB]" >&2
  exit 1
fi

# Only one raw file is kept in bronze: older downloads are moved to an archive prefix
aws --endpoint-url "$ENDPOINT" s3 mv --recursive \
  "s3://$BUCKET/$PREFIX/bronze/regularite_tgv_liaisons/" "s3://$BUCKET/$PREFIX/archive/" \
  --exclude "*" --include "*.csv" --exclude "*_${DAY}.csv" || true

# No underscore in metadata keys: the S3 proxy drops such headers (SignatureDoesNotMatch)
aws --endpoint-url "$ENDPOINT" s3 cp "$FILE" "s3://$BUCKET/$KEY" \
  --metadata "source=$SOURCE_URL,download-date=$DAY,sha256=$SHA,license=ODbL"

cat >"$TMP/manifest.json" <<EOF
{"dataset": "Regularite mensuelle TGV par liaisons (SNCF Voyageurs / AQST)",
 "source_url": "$SOURCE_URL", "license": "ODbL 1.0",
 "download_date": "$DAY", "bytes": $SIZE, "lines": $LINES, "sha256": "$SHA",
 "s3_key": "s3://$BUCKET/$KEY"}
EOF
aws --endpoint-url "$ENDPOINT" s3 cp "$TMP/manifest.json" "s3://$BUCKET/$PREFIX/bronze/_manifest/manifest_${DAY}.json"

aws --endpoint-url "$ENDPOINT" s3 ls "s3://$BUCKET/$PREFIX/bronze/" --recursive
echo "[ingest] done $(date -u +%FT%TZ)"
