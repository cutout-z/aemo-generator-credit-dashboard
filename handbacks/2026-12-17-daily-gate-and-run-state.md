---
project: AEMO Generator Credit dashboard
agent: claude
branch: fix/daily-gate-and-run-state
pr: cutout-z/aemo-generator-credit-dashboard#46
status: PR #46 open at c268111 (review round 2 addressed, gate OK); not merged
closes: []
noticed:
  - "POAT220 daily CF reached 1.135 and 1.162 (2 and 13 Nov 2026), under the 1.25 hydro bound -> done: reported in PR #46, no change because it is in bounds"
  - "lane clone docs/data dirty from the 15 and 16 Dec 2026 failed runs -> done: run-update.sh restores docs/data before the sync (test_the_next_run_starts_from_the_last_commit); the first run archives the leftovers in .git/run-update/rejected-docs-data.tar.gz"
  - "published processed-cache/generators.feather still holds HUMEV at 29 MW -> done: fetch_generators rewrites the cache when an override changes it, and the next run publishes it (test_cached_metadata_gets_the_overrides)"
  - "PR #46's first before-count ran origin/main's pipeline with this branch's tests -> done: relabelled in the PR body"
outstanding:
  - "to-do: after merge, read the next daily lane run's log: gate passes, November published, the leftover docs/data archived and restored; blocked on: PR #46 merge and the next 21:15 UTC run"
---

# Daily lane: gate failure, failed-run record, data status, HUMEV capacity

Branch `fix/daily-gate-and-run-state`, PR #46. Commits 2310cbc (first round) and c268111 (review round 2).

## What changed

| Finding | Outcome |
|---|---|
| The daily lane failed its pytest gate from 15 Dec 2026 on HUMEV daily CF 1.35 | HUMEV gets the 58 MW station override like HUMENSW: AEMO dispatched HUMEV at 40 MW on 9-13 Nov 2026 while HUMENSW sat at 0. The bound test is unchanged |
| A failed run left no record, and its files stayed in docs/data as the next run's baseline | run-update.sh records any non-zero exit after the lock (stage, exit code) in `.git/run-update`, keeps the rejected files in one archive, restores docs/data to HEAD (docs/data only, never -x), and restores before each sync too |
| The publish check passed a missing manifest | `check-publishable` refuses a missing, unreadable, invalid or failed manifest |
| The page gave no sign the data was stale | App bar: data month and NEM update date; "Stale" with the reasons in words under the bar; "Update status unavailable" when run_status.json does not load |
| A portfolio with HUMENSW and HUMEV counts Hume twice | Disclosed on the portfolio coverage line and in README |
| Step 3b-fix was untested; the cached generators.feather kept the registered figure | `apply_capacity_overrides_to_history()` is tested with the HUMEV days; the cache is rewritten when an override changes it |

## Evidence

- Gate at c268111: 677 passed, 2 skipped; verify-design and verify-interactions pass; gate OK. origin/main: 654 passed, 2 skipped.
- The review's new tests on 2310cbc: run-update and data-status tests 13 failed, 6 passed; capacity tests fail to import, and with the import removed the cache and portfolio tests fail.
- The run-update tests use the real script and real git against a local bare origin.
- Browser (Playwright): fresh, stale, 404 and bad-JSON status at 1280 and 390 px; the Hume portfolio note; no page errors or overflow.
- Not run: the lane itself; the NAS was not touched.

## Rulings

- Ruling: the failure record lives in the clone's `.git/run-update`, not docs/data, because docs/data is restored after a failure and the published copy must keep the last passing run; if wrong: the record is not on the public page, only in the lane clone and its run log.
- Ruling: Hume's double count is disclosed, not fixed in the portfolio arithmetic, because each DUID's own capacity is right and a shared-capacity model is a wider change; if wrong: a portfolio holding both still shows 116 MW, with the note.
- Ruling: a rejected push keeps its local commit, because the data passed the gate and the next run pushes it; if wrong: a push rejected for a reason the next run also hits fails again, and each failure is recorded.
