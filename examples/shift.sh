#!/usr/bin/env bash
# CronJob shift-change drill against a running instance (docker compose up -d).
#
#   ./examples/shift.sh [BASE_URL]
#
# Part 1 (shift change): a schedule's next round must wait for the previous
# round's Job to fully exit.  The previous Job is foreground-deleted by UID,
# the pending start is kept, and once the blocking finalizer is confirmed the
# next round's Job appears automatically.
#
# Part 2 (same-name retry): an unrelated Job holds the pending Job's name.
# The conflict is reported, the pending record is kept, the completed
# deletion stays completed, and removing the occupant lets the pending round
# start — no backfill of older times, one Job per schedule time.
set -euo pipefail

BASE="${1:-http://localhost:8000}"
API="$BASE/api/v1"
RUN="$(date +%s)-$RANDOM"
SCHED="nightly-$RUN"
CM="shift-state-$RUN"
SQUATTER="squatter-$RUN"
T1=$(( $(date +%s) / 60 * 60 ))          # this minute, Unix seconds
T2=$(( T1 + 60 ))
T3=$(( T2 + 60 ))
JOB1="$SCHED-$T1"
JOB2="$SCHED-$T2"

say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
show() { if command -v jq >/dev/null; then jq .; else cat; fi; }
field() { python3 -c 'import json,sys; d=json.load(sys.stdin); print(eval(sys.argv[1]))' "$1"; }
post() { curl -sS -X POST "$API/$1" -H 'content-type: application/json' -d "$2"; }

say "health"
curl -fsS "$BASE/healthz" | show

say "part 1: shift change — tick T1 starts the first round"
post "cronjobs/$SCHED/shift" "{\"scheduled_at\":$T1,\"job_name\":\"$JOB1\"}" | show

say "hold the round's exit with a finalizer (simulating a long cleanup)"
CM_JSON=$(curl -fsS -X POST "$API/configmaps" -H 'content-type: application/json' \
  -d "{\"name\":\"$CM\",\"finalizers\":[\"example.com/hold\"]}")
CM_UID=$(echo "$CM_JSON" | field 'd["configmap"]["uid"]')
post "configmaps/$CM/owners" "{\"job_name\":\"$JOB1\"}" | show

say "tick T2: previous round is deleted by UID, next round waits"
post "cronjobs/$SCHED/shift" "{\"scheduled_at\":$T2,\"job_name\":\"$JOB2\"}" | show

say "query: current Job UID, pending start time, blocking reason"
curl -fsS "$API/cronjobs/$SCHED" | show

say "a late tick (T1 again) is stale — not backfilled"
post "cronjobs/$SCHED/shift" "{\"scheduled_at\":$T1,\"job_name\":\"$SCHED-late\"}" | show

say "confirm the finalizer: previous round exits, T2 round starts automatically"
post "configmaps/$CM/finalizers/complete" \
  "{\"finalizer\":\"example.com/hold\",\"uid\":\"$CM_UID\"}" | show
curl -fsS "$API/cronjobs/$SCHED" | show

say "part 2: same-name conflict — an unrelated Job occupies the pending name"
post "jobs" "{\"name\":\"$SQUATTER\"}" | show
post "cronjobs/$SCHED/shift" "{\"scheduled_at\":$T3,\"job_name\":\"$SQUATTER\"}" | show

say "query: conflict reported, pending kept, previous deletion stays done"
curl -fsS "$API/cronjobs/$SCHED" | show
echo "previous round $JOB2: $(curl -sS -o /dev/null -w '%{http_code}' "$API/jobs/$JOB2") (404 = deletion completed)"

say "retrying T3 with a different name still uses the first-registered name"
post "cronjobs/$SCHED/shift" "{\"scheduled_at\":$T3,\"job_name\":\"$SCHED-renamed\"}" | show

say "remove the occupant: the pending round starts on this reconcile"
curl -fsS -X DELETE "$API/jobs/$SQUATTER" | show
curl -fsS "$API/cronjobs/$SCHED" | show

say "T3 is spent now — re-reporting it is a duplicate, no second Job"
post "cronjobs/$SCHED/shift" "{\"scheduled_at\":$T3,\"job_name\":\"$SQUATTER\"}" | show

say "event log for the schedule"
SCHED_UID=$(curl -fsS "$API/cronjobs/$SCHED" | field 'd["cronjob"]["uid"]')
curl -fsS "$API/events?subject_uid=$SCHED_UID&limit=20" | show
