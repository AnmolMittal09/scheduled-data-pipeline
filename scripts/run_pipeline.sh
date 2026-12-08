#!/usr/bin/env bash

set -e

source "$HOME/scheduled-data-pipeline/scripts/setup_env.sh"

BATCH_DATE="${1:?Batch date is required}"

HOLD_SECONDS="${2:-0}"

: "${DB_PASSWORD:?Database password is required}"

cd "$PROJECT_DIR"

echo "Pipeline started for $BATCH_DATE"

echo "Starting extraction"

spark-submit \
    --master 'local[2]' \
    --driver-memory 1g \
    --jars jars/postgresql-42.7.8.jar \
    scripts/extract_data.py \
    --batch-date "$BATCH_DATE"

echo "Extraction completed"

echo "Starting transformation"

spark-submit \
    --master 'local[2]' \
    --driver-memory 1g \
    --conf spark.sql.shuffle.partitions=4 \
    scripts/transform_data.py \
    --batch-date "$BATCH_DATE" \
    --hold-seconds "$HOLD_SECONDS"
 
echo "Transformation completed"

echo "Pipeline completed successfully"
