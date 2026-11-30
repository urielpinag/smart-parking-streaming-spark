#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONTAINER="spark-cluster-spark-notebook-1"
TARGET="/opt/spark/work-dir/proyecto_2"

echo "Syncing $PROJECT_DIR -> $CONTAINER:$TARGET ..."
docker exec "$CONTAINER" mkdir -p "$TARGET" "$TARGET/checkpoints" "$TARGET/docs/screenshots"

docker cp "$PROJECT_DIR/src" "$CONTAINER:$TARGET/"
docker cp "$PROJECT_DIR/jars" "$CONTAINER:$TARGET/"
docker cp "$PROJECT_DIR/sql" "$CONTAINER:$TARGET/"
docker cp "$PROJECT_DIR/docs/generate_diagram.py" "$CONTAINER:$TARGET/docs/"
if [ -f "$PROJECT_DIR/.env" ]; then
  docker cp "$PROJECT_DIR/.env" "$CONTAINER:$TARGET/.env"
fi

echo "Done. Files synced to $CONTAINER:$TARGET"
