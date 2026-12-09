#!/usr/bin/env bash

set -e

source "$HOME/scheduled-data-pipeline/scripts/setup_env.sh"

BATCH_DATE="${1:?Batch date is required}"

: "${DB_PASSWORD:?Database password is required}"

cd "$PROJECT_DIR"

echo "Starting extraction for $BATCH_DATE"

spark-submit \
    --master 'local[2]' \
    --driver-memory 1g \
    --jars jars/postgresql-42.7.8.jar \
    scripts/extract_data.py \
    --batch-date "$BATCH_DATE"

echo "Extraction completed successfully"
