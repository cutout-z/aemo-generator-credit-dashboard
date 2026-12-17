#!/usr/bin/env bash
set -euo pipefail

APP_DIR="${APP_DIR:-/workspace/repos/aemo-generator-credit-dashboard}"
PYTHON="${PYTHON:-${APP_DIR}/.venv/bin/python}"
PIPELINE_ARGS="${PIPELINE_ARGS:---months-back 2 --refresh-mlf}"
RUN_TESTS="${RUN_TESTS:-1}"
PUSH_CHANGES="${PUSH_CHANGES:-1}"
RUN_RAW_CACHE_PRUNE="${RUN_RAW_CACHE_PRUNE:-1}"
COMMIT_MESSAGE_PREFIX="${COMMIT_MESSAGE_PREFIX:-Update AEMO generator credit data}"
# A failed run's record, kept inside the clone's .git so that neither the
# docs/data restore below nor any git command touches it.
RUN_STATE_DIR="${RUN_STATE_DIR:-${APP_DIR}/.git/run-update}"
# This file, and its checksum as this run read it: the sync below can replace it.
SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)/$(basename "${BASH_SOURCE[0]}")"
SELF_SUM="$(cksum < "${SELF}")"

# One run per clone at a time. The daily, reference, constraints and mlf lanes
# all run this script on the SAME clone, venv and nemosis cache, but the NAS
# scheduler locks per job name, so they could overlap: on 2026-10-12 the
# Monday reference run started while the daily run was still going, and the
# two (13 GB + 3 GB RSS, both swapping) drove the NAS to load 50. A flock is
# released by the kernel when the holder dies, so it cannot go stale. A run
# that cannot get the lock waits, then gives up loudly (exit 75), never in
# parallel.
RUN_LOCK_FILE="${RUN_LOCK_FILE:-${APP_DIR}/.git/run-update.lock}"
RUN_LOCK_WAIT_SECONDS="${RUN_LOCK_WAIT_SECONDS:-7200}"
if [[ "${RUN_UPDATE_REEXEC:-0}" == "1" ]] && { true >&9; } 2>/dev/null; then
  # Re-executed after the sync (below): fd 9 is the lock this run already
  # holds, and reopening it would drop the lock. Check it is still held.
  if ! flock -n 9; then
    echo "SKIP: re-executed without the lock on ${RUN_LOCK_FILE}." >&2
    exit 75
  fi
else
  exec 9>"${RUN_LOCK_FILE}"
  if ! flock -n 9; then
    echo "Another run holds ${RUN_LOCK_FILE}; waiting up to ${RUN_LOCK_WAIT_SECONDS}s."
    if ! flock -w "${RUN_LOCK_WAIT_SECONDS}" 9; then
      echo "SKIP: ${RUN_LOCK_FILE} still held after ${RUN_LOCK_WAIT_SECONDS}s; not running in parallel." >&2
      exit 75
    fi
    echo "Lock acquired; continuing."
  fi
fi

cd "${APP_DIR}"

# docs/data is the published dataset. A failed run must not leave its rejected
# files there: the next run's `git add docs/data/` would publish any it does not
# rewrite, ungated; the continuity guard and the AER cross-check read the
# working tree's copy; and the writers that skip a file whose facts are
# unchanged compare against it. Keep them aside (one archive, replaced each
# time), then put docs/data back to the last commit, untracked files included.
# Only docs/data, and never -x: ignored files stay.
restore_docs_data() {
  local why="$1" kept
  git reset -q -- docs/data
  kept="$(git ls-files --modified --others --exclude-standard -- docs/data | wc -l | tr -d ' ')"
  if [[ "${kept}" -eq 0 ]]; then
    return 0
  fi
  mkdir -p "${RUN_STATE_DIR}"
  git ls-files -z --modified --others --exclude-standard -- docs/data \
    | while IFS= read -r -d '' f; do if [[ -e "${f}" ]]; then printf '%s\0' "${f}"; fi; done \
    | tar -czf "${RUN_STATE_DIR}/rejected-docs-data.tar.gz" --null -T - \
    || echo "WARN: could not keep the rejected docs/data files aside" >&2
  echo "Restoring docs/data to $(git rev-parse --short HEAD) (${why}); ${kept} changed paths kept in ${RUN_STATE_DIR}/rejected-docs-data.tar.gz"
  git checkout -- docs/data
  git clean -fdq -- docs/data
}

# Every non-zero exit after the lock is recorded with its stage and exit code
# in ${RUN_STATE_DIR}: last-failure.json (replaced only by a later failure),
# failures.log (the last 200), and, when the run wrote one, its own manifest
# marked failed in failed-run/run_status.json. Then docs/data is restored, and
# the run exits with the failing command's code.
stage="sync"
on_exit() {
  local rc=$?
  trap - EXIT
  trap '' HUP INT TERM
  if [[ "${rc}" -eq 0 ]]; then
    exit 0
  fi
  set +e
  local when head
  when="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  head="$(git rev-parse --short HEAD 2>/dev/null)"
  echo "FAILED: stage ${stage} exited ${rc}." >&2
  mkdir -p "${RUN_STATE_DIR}"
  printf '{"result": "failed", "stage": "%s", "exit_code": %d, "finished_utc": "%s", "head": "%s"}\n' \
    "${stage}" "${rc}" "${when}" "${head}" > "${RUN_STATE_DIR}/last-failure.json"
  printf '%s stage=%s exit=%d head=%s\n' "${when}" "${stage}" "${rc}" "${head}" >> "${RUN_STATE_DIR}/failures.log"
  tail -n 200 "${RUN_STATE_DIR}/failures.log" > "${RUN_STATE_DIR}/failures.log.tmp" \
    && mv "${RUN_STATE_DIR}/failures.log.tmp" "${RUN_STATE_DIR}/failures.log"
  rm -rf "${RUN_STATE_DIR}/failed-run"
  if [[ -f docs/data/run_status.json ]] && ! git diff --quiet HEAD -- docs/data/run_status.json; then
    mkdir -p "${RUN_STATE_DIR}/failed-run"
    cp docs/data/run_status.json "${RUN_STATE_DIR}/failed-run/run_status.json"
    "${PYTHON}" -m src.run_status mark-failed "${RUN_STATE_DIR}/failed-run" "stage ${stage} exited ${rc}" \
      || echo "WARN: could not mark ${RUN_STATE_DIR}/failed-run/run_status.json failed" >&2
  fi
  restore_docs_data "failed run" || echo "WARN: could not restore docs/data" >&2
  exit "${rc}"
}
trap on_exit EXIT
# A run stopped by a signal exits 128+N, so on_exit records it as a failure.
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ -f "${RUN_STATE_DIR}/last-failure.json" ]]; then
  echo "Last recorded failure: $(cat "${RUN_STATE_DIR}/last-failure.json")"
fi
# Start from the last commit whatever the last run did (a run stopped by
# SIGKILL runs no trap).
restore_docs_data "left by an earlier run"

git fetch origin main
git checkout main
# Self-heal: this clone only ever holds regeneratable pipeline data commits, so
# when GitHub main has been rewritten (force-push/rebase) a fast-forward becomes
# impossible. Reset onto the fetched remote instead of aborting — a bare
# `git pull --ff-only` under `set -e` exits 128 and stalls the lane.
if ! git pull --ff-only origin main; then
  echo "origin/main is not fast-forwardable (rewritten?) — resetting onto it."
  git reset --hard origin/main
fi

# bash reads a script as it runs, from the file it opened; the sync replaces
# the file, so a run goes on with the copy it started with. When the sync
# changed this script, run the new copy from the top instead (once: the new
# copy does not re-execute itself again). The lock on fd 9 survives the exec.
if [[ "$(cksum < "${SELF}")" != "${SELF_SUM}" ]]; then
  if [[ "${RUN_UPDATE_REEXEC:-0}" == "1" ]]; then
    echo "WARN: ${SELF} changed again after a re-exec; going on with this copy." >&2
  else
    echo "${SELF} changed in the sync; running the new copy."
    trap - EXIT HUP INT TERM
    RUN_UPDATE_REEXEC=1 exec bash "${SELF}" "$@"
  fi
fi

stage="pipeline"
RUN_STARTED_UTC="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
"${PYTHON}" -m src.main ${PIPELINE_ARGS}

if [[ "${RUN_TESTS}" == "1" ]]; then
  # Full suite: test_outputs (post-pipeline validation incl. freshness),
  # settled-history guard, station aggregation, processed cache, intermittent
  # quality. Previously only test_outputs.py ran; the other four existed but
  # were never executed by the daily lane.
  # A failing gate stops the run before anything is added, committed or
  # pushed: the published copy keeps the last run that passed, and the page
  # dates itself from that copy.
  stage="tests"
  "${PYTHON}" -m pytest tests/ -v
fi

# A manifest that is missing, unreadable, marked failed or older than this
# run's pipeline is never published.
stage="publish-check"
"${PYTHON}" -m src.run_status check-publishable docs/data "${RUN_STARTED_UTC}"

# Raw-cache prune runs AFTER the publish (and on no-change days, which are
# most days), still inside the flock, and can never fail the run: a prune
# error used to abort under `set -e` before `git add`, blocking the publish.
prune_raw_cache() {
  if [[ "${RUN_RAW_CACHE_PRUNE}" == "1" ]]; then
    APP_DIR="${APP_DIR}" PYTHON="${PYTHON}" "${APP_DIR}/deploy/prune-raw-cache.sh" \
      || echo "WARN: raw-cache prune failed (exit $?)"
  fi
}

stage="commit"
git add docs/data/

if git diff --cached --quiet; then
  echo "No publishable docs/data changes."
  # A commit whose push was rejected stays local (docs/data went through its
  # run's gate); this run built the same data, so publish that commit.
  if [[ "${PUSH_CHANGES}" == "1" && -n "$(git rev-list origin/main..HEAD)" ]]; then
    echo "Pushing the commit an earlier run could not push."
    stage="push"
    git push origin main
  fi
  prune_raw_cache
  exit 0
fi

git config user.name "${GIT_AUTHOR_NAME:-aemo-nas-bot}"
git config user.email "${GIT_AUTHOR_EMAIL:-aemo-nas-bot@users.noreply.github.com}"
# Label with the NEM date (AEST, UTC+10 all year; a POSIX TZ, no tzdata needed).
# A UTC label read a day early: the daily run starts 21:15 UTC, 07:15 AEST next day.
git commit -m "${COMMIT_MESSAGE_PREFIX} $(TZ=AEST-10 date +%Y-%m-%d)"

if [[ "${PUSH_CHANGES}" == "1" ]]; then
  stage="push"
  git push origin main
else
  echo "PUSH_CHANGES=0; commit created but not pushed."
fi

prune_raw_cache
