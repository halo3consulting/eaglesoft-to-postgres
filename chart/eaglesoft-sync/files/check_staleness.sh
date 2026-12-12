#!/bin/sh
# Alert through Pushover when no sync has succeeded recently.
#
# Sync jobs send their own failure alerts, so a job that never starts (image pull
# failure, suspended CronJob, ...) is silent: on 2026-12-11 a rejected registry
# credential stopped every sync for 28 hours with no alert. This check runs from a
# public image and only looks at the result: the newest successful row in sync_runs.
#
# Runs under busybox sh in postgres:*-alpine. Exits 0 when fresh, 1 otherwise.
# Needs PGHOST/PGDATABASE/PGUSER/PGPASSWORD, PUSHOVER_TOKEN/PUSHOVER_USER,
# MAX_AGE_MINUTES and REMINDER_AFTER_MINUTES.
set -u

RETRY_DELAY="${RETRY_DELAY:-20}"
export PGCONNECT_TIMEOUT=10

# sync_runs stores naive timestamps written by the sync pods, whose clock is UTC.
QUERY="SELECT COALESCE(floor(extract(epoch FROM (now() AT TIME ZONE 'UTC') - max(end_time)) / 60)::bigint, -1)
       FROM sync_metadata.sync_runs WHERE status = 'success'"

urlencode() {
  printf '%s' "$1" | sed -e 's/%/%25/g' -e 's/&/%26/g' -e 's/+/%2B/g' -e 's/ /%20/g'
}

# alert PRIORITY MESSAGE (always exits 1, so the Job also shows as failed)
alert() {
  echo "ALERT: $2" >&2
  if [ -z "${PUSHOVER_TOKEN:-}" ] || [ -z "${PUSHOVER_USER:-}" ]; then
    echo "PUSHOVER_TOKEN / PUSHOVER_USER are missing; no alert sent" >&2
    exit 1
  fi
  body="token=$PUSHOVER_TOKEN&user=$PUSHOVER_USER&priority=$1"
  body="$body&title=$(urlencode 'Eaglesoft sync is stale')&message=$(urlencode "$2")"
  for attempt in 1 2 3; do
    if wget -q -T 20 -O /dev/null --post-data "$body" https://api.pushover.net/1/messages.json; then
      echo "Pushover alert sent" >&2
      exit 1
    fi
    echo "Pushover attempt $attempt failed" >&2
    [ "$attempt" = 3 ] || sleep "$RETRY_DELAY"
  done
  exit 1
}

age=""
for attempt in 1 2 3; do
  if age=$(psql -X -A -t -v ON_ERROR_STOP=1 -c "$QUERY"); then
    break
  fi
  age=""
  echo "Database attempt $attempt failed" >&2
  [ "$attempt" = 3 ] || sleep "$RETRY_DELAY"
done

case "$age" in
  -1) alert 1 "No successful sync has ever been recorded." ;;
  '' | *[!0-9]*) alert 1 "Could not read the sync history from the reporting database, so sync status is unknown." ;;
esac

if [ "$age" -le "$MAX_AGE_MINUTES" ]; then
  echo "OK: last successful sync finished $age minutes ago (limit $MAX_AGE_MINUTES)"
  exit 0
fi

# High priority when it first goes stale, then normal-priority reminders.
priority=1
[ "$age" -le "$REMINDER_AFTER_MINUTES" ] || priority=0
alert "$priority" "No sync has succeeded for $age minutes (limit $MAX_AGE_MINUTES). Check for pods stuck in ImagePullBackOff."
