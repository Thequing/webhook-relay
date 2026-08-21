#!/usr/bin/env bash
set -euo pipefail

echo "Applying migrations..."
alembic upgrade head

echo "Starting web, worker, and beat..."
exec honcho start
