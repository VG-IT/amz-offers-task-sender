#!/usr/bin/env bash
# Cron wrapper for the live dispatch (em-products live offer checks and
# catalog fetches → SP-API workers), with flock. One cycle per run:
#
#   * * * * * /home/Admin/scripts/run_amz_live_dispatch.sh \
#     >> /tmp/amz_live_dispatch_cron.log 2>&1
#
# Extra args go to the CLI, e.g. --no-catalog.
# If the previous run still holds the lock, exit 0.
# Env from: /home/Admin/.em_celery/amz_offers_sender.env (BROKER_URL etc.)
# Config:   EM_SPAPI_CELERY_CONFIG (default ~/.em_celery/config.ini) needs
#           [em_products] base_url / token and [live_dispatch] spapi_marketplaces.

set -euo pipefail

ENV_FILE="${AMZ_OFFERS_SENDER_ENV:-${HOME}/.em_celery/amz_offers_sender.env}"
APP_ROOT="${AMZ_OFFERS_APP_ROOT:-${HOME}/amz-offers-task-sender}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

export EM_SPAPI_CELERY_LOG_TO_FILE="${EM_SPAPI_CELERY_LOG_TO_FILE:-0}"

if [[ -f "${ENV_FILE}" ]]; then
  # shellcheck source=/dev/null
  source "${ENV_FILE}"
fi

APP_ROOT="${AMZ_OFFERS_APP_ROOT:-${APP_ROOT}}"
export EM_SPAPI_CELERY_CONFIG="${EM_SPAPI_CELERY_CONFIG:-${HOME}/.em_celery/config.ini}"

if [[ -z "${BROKER_URL:-}" ]]; then
  echo "[amz_live_dispatch] BROKER_URL is not set (see ${ENV_FILE})" >&2
  exit 1
fi
export BROKER_URL

# Nested re-entry after flock acquired.
if [[ "${AMZ_LIVE_HOLDING_LOCK:-0}" == "1" ]]; then
  cd "${APP_ROOT}"
  exec uv run amz_live_dispatch "$@"
fi

export AMZ_LIVE_HOLDING_LOCK=1
exec "${SCRIPT_DIR}/run_with_lock.sh" amz_live_dispatch \
  "${SCRIPT_DIR}/run_amz_live_dispatch.sh" "$@"
