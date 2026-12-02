#!/usr/bin/env bash
# Kept for existing instructions: same as `crdb2spanner worker-image build` (GCP_PROJECT, REGION,
# REPO and LOCAL_DOCKER=1 are read from the environment).
set -euo pipefail
cd "$(dirname "$0")/.."
if ! command -v crdb2spanner >/dev/null 2>&1 && [ -f .venv/bin/activate ]; then . .venv/bin/activate; fi
args=()
[ -n "${LOCAL_DOCKER:-}" ] && args+=(--local-docker)
[ -n "${TAG:-}" ] && args+=(--image "${REGION:-europe-west2}-docker.pkg.dev/${GCP_PROJECT}/${REPO:-c2s}/worker:${TAG}")
exec crdb2spanner worker-image build "${args[@]}" "$@"
