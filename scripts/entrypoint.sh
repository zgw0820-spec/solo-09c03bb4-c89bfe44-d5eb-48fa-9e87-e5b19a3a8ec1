#!/bin/sh
# Entry point: generate the deterministic sample segments on first boot and
# start the standard-library HTTP server.
set -eu

DATA_DIR="${WORKBENCH_DATA:-/data}"
SAMPLE_DIR="$DATA_DIR/samples"
mkdir -p "$SAMPLE_DIR"

# Sample generation is idempotent: it overwrites the known sample files.
export PYTHONPATH="/opt/workbench:${PYTHONPATH:-}"
python -m app.samples_cli --output-dir "$SAMPLE_DIR"

exec python -m app.server --host 0.0.0.0 --port 8080 \
    --data-dir "$DATA_DIR" --sample-dir "$SAMPLE_DIR"
