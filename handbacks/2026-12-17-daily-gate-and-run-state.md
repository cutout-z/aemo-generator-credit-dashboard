---
project: AEMO Generator Credit dashboard
agent: claude
branch: fix/daily-gate-and-run-state
pr: cutout-z/aemo-generator-credit-dashboard#46
status: PR #46 open at 1a19504 (review round 3 addressed, gate OK); not merged
closes: []
noticed:
  - "POAT220 daily CF reached 1.135 and 1.162 (2 and 13 Nov 2026), under the 1.25 hydro bound -> done: reported in PR #46, no change because it is in bounds"
  - "lane clone docs/data dirty from the 15 and 16 Dec 2026 failed runs -> done: run-update.sh restores docs/data before the sync (test_the_next_run_starts_from_the_last_commit); the first run archives the leftovers in .git/run-update/rejected-docs-data.tar.gz"
  - "published processed-cache/generators.feather still holds HUMEV at 29 MW -> done: fetch_generators rewrites the cache when an override changes it, and the next run publishes it (test_cached_metadata_gets_the_overrides)"
  - "PR #46's first before-count ran origin/main's pipeline with this branch's tests -> done: relabelled in the PR body"
  - "the first lane run after merge executes origin/main's run-update.sh to the end (no record, restore or publish check) -> done: the re-exec covers later script changes; the PR body and deploy/README.md say what the first run does"
  - "a GenInfo artifact put back by a restore on the same edition (a same-edition republication) is not republished; only a missing or different edition is -> done: named in the PR body as not covered, because the published payload carries no content fingerprint to compare"
  - "GenInfo events_by_duid is set only on runs that download a workbook, so per-unit GenInfo events appear only on those runs -> done: left as is, outside this PR's ask; the republish path keeps the no-download behaviour"
outstanding:
  - "to-do: after merge, read the next two daily lane runs' logs: the first (old script) passes its gate and publishes November; the second prints the restore and, on any failure, a record in .git/run-update; blocked on: PR #46 merge and the next 21:15 UTC runs"
---

# Daily lane: gate failure, failed-run record, data status, HUMEV capacity

Branch `fix/daily-gate-and-run-state`, PR #46. Commits 2310cbc (first round), c268111 (review round 2) and 1a19504 (review round 3).

## What changed

| Finding | Outcome |
|---|---|
| The daily lane failed its pytest gate from 15 Dec 2026 on HUMEV daily CF 1.35 | HUMEV gets the 58 MW station override like HUMENSW: AEMO dispatched HUMEV at 40 MW on 9-13 Nov 2026 while HUMENSW sat at 0. The bound test is unchanged |
| A failed run left no record, and its files stayed in docs/data as the next run's baseline | run-update.sh records any non-zero exit after the lock (stage, exit code) in `.git/run-update`, keeps the rejected files in one archive, restores docs/data to HEAD (docs/data only, never -x), and restores before each sync too |
| The publish check passed a missing manifest | `check-publishable` refuses a missing, unreadable, invalid or failed manifest |
| The page gave no sign the data was stale | App bar: data month and NEM update date; "Stale" with the reasons in words under the bar; "Update status unavailable" when run_status.json does not load |
| A portfolio with HUMENSW and HUMEV counts Hume twice | Disclosed on the portfolio coverage line and in README |
| A changed run-update.sh only took effect on the run after the one that pulled it | The run re-executes the new copy once after the sync, keeping its lock; the first run after this merge still runs origin/main's copy to the end |
| A run stopped by a signal left no record | HUP, INT and TERM exit 129, 130 and 143 through on_exit |
| A restore after a failed GenInfo-edition run left gen_info.json on the old edition for good | The no-download branch republishes from the stored snapshot when the published edition is missing or differs |
| check-publishable accepted the committed manifest when the pipeline wrote none | It takes the pipeline's start time and refuses a manifest that finished before it |
| Step 3b-fix was untested; the cached generators.feather kept the registered figure | `apply_capacity_overrides_to_history()` is tested with the HUMEV days; the cache is rewritten when an override changes it |

## Evidence

- Gate at 1a19504: 685 passed, 2 skipped; verify-design and verify-interactions pass; gate OK. origin/main: 654 passed, 2 skipped.
- November at 1a19504: data/ put in the lane's state by origin/main's pipeline (HUMEV at 29 MW, the three warnings), then this head's pipeline with the lane's arguments (exit 0, override applied) and pytest tests/: 685 passed, 2 skipped. Download cache deleted afterwards.
- Round 3's new tests on c268111: 8 failed, 50 passed (signals, re-exec, manifest age, GenInfo republish).
- The review's new tests on 2310cbc: run-update and data-status tests 13 failed, 6 passed; capacity tests fail to import, and with the import removed the cache and portfolio tests fail.
- The run-update tests use the real script and real git against a local bare origin.
- Browser (Playwright): fresh, stale, 404 and bad-JSON status at 1280 and 390 px; the Hume portfolio note; no page errors or overflow.
- Not run: the lane itself; the NAS was not touched.

## Rulings

- Ruling: the failure record lives in the clone's `.git/run-update`, not docs/data, because docs/data is restored after a failure and the published copy must keep the last passing run; if wrong: the record is not on the public page, only in the lane clone and its run log.
- Ruling: Hume's double count is disclosed, not fixed in the portfolio arithmetic, because each DUID's own capacity is right and a shared-capacity model is a wider change; if wrong: a portfolio holding both still shows 116 MW, with the note.
- Ruling: a rejected push keeps its local commit, because the data passed the gate and, while origin has not moved, the next run pushes it; when origin has moved, the existing reset onto origin/main drops it and the run regenerates the data; if wrong: one day's data waits a run.
- Ruling: the GenInfo republish compares editions only, because the published payload has no content fingerprint and comparing fetched times would rewrite gen_info.json wherever the snapshot was fetched apart from the published file; if wrong: a same-edition republication put back by a restore stays until AEMO's next change.
