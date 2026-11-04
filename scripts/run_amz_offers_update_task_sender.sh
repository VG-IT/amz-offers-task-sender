#!/usr/bin/env bash
# VPS cron wrapper for amz-offers-task-sender, with flock.
#
# Preferred (all marketplaces, global cart→ads→catalog phases):
#   /home/Admin/scripts/run_amz_offers_update_task_sender.sh \
#     >> /data/logs/amz_offers_update_task_sender.log 2>&1
#
# Single marketplace (ad-hoc / debug):
#   /home/Admin/scripts/run_amz_offers_update_task_sender.sh TR \
#     >> /data/logs/amz_offers_update_task_sender_tr.log 2>&1
#
# Extra CLI args after the optional marketplace are forwarded to the sender:
#   run_amz_offers_update_task_sender.sh --tiers catalog --min-fetch-age-days 3
#   run_amz_offers_update_task_sender.sh TR --tiers catalog --min-fetch-age-days 3
#
# Cron (every 4 hours, offset from repricer): 45 */4 * * *
# If a previous run still holds the lock, exit 0.
# Env from: /home/Admin/.em_celery/amz_offers_sender.env

set -euo pipefail

ENV_FILE="${AMZ_OFFERS_SENDER_ENV:-${HOME}/.em_celery/amz_offers_sender.env}"
APP_ROOT="${AMZ_OFFERS_APP_ROOT:-${HOME}/amz-offers-task-sender}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Prefer cron/stdout logs; avoid duplicating into the rotating file handler.
export EM_SPAPI_CELERY_LOG_TO_FILE="${EM_SPAPI_CELERY_LOG_TO_FILE:-0}"

if [[ -f "${ENV_FILE}" ]]; then
  # shellcheck source=/dev/null
  source "${ENV_FILE}"
fi

# Re-read APP_ROOT after sourcing env (env may override).
APP_ROOT="${AMZ_OFFERS_APP_ROOT:-${APP_ROOT}}"

MARKETPLACE="${1:-}"
# Split the leading marketplace token from optional extra CLI args, e.g.
#   run.sh TR --min-fetch-age-days 3   → marketplace=TR + extras
#   run.sh --min-fetch-age-days 3      → all marketplaces + extras
if [[ "${MARKETPLACE}" == -?* ]]; then
  MARKETPLACE=""
elif [[ -n "${MARKETPLACE}" ]]; then
  shift
fi
EXTRA_ARGS=("$@")

case "${MARKETPLACE}" in
  ""|ALL|all)
    LOCK_NAME="amz_offers_update_all"
    RUN_ARGS=()
    REENTRY_TOKEN="ALL"
    ;;
  *)
    mp_lower="$(echo "${MARKETPLACE}" | tr '[:upper:]' '[:lower:]')"
    LOCK_NAME="amz_offers_update_${mp_lower}"
    RUN_ARGS=(-m "${MARKETPLACE}")
    REENTRY_TOKEN="${MARKETPLACE}"
    ;;
esac

# Nested re-entry after flock acquired.
if [[ "${AMZ_OFFERS_HOLDING_LOCK:-0}" == "1" ]]; then
  cd "${APP_ROOT}"
  exec ./scripts/amz_offers_update_task_sender.sh \
    ${RUN_ARGS[@]+"${RUN_ARGS[@]}"} ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
fi

export AMZ_OFFERS_HOLDING_LOCK=1
exec "${SCRIPT_DIR}/run_with_lock.sh" "${LOCK_NAME}" \
  "${SCRIPT_DIR}/run_amz_offers_update_task_sender.sh" "${REENTRY_TOKEN}" \
  ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
