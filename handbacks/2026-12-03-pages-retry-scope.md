---
project: aemo-generator-credit-dashboard
agent: claude
branch: fix/pages-retry-scope
pr: cutout-z/aemo-generator-credit-dashboard#40
status: merged 3c6d258aa; first live deploy (run 47121439227) passed without a retry
closes: [c97cf1968f5fa1040]
noticed:
  - "Scratch repo is still public, its Pages site is off -> blocked: deleting it needs the owner's GitHub login (To-Do)"
  - "Squash merges showed a personal email -> done: the owner changed the setting; commit 3c6d258aa uses the noreply address"
  - "monthly-update deploy path not run -> blocked: running it re-runs the data pipeline; test on its next real use"
outstanding:
  - "to-do [mac-local] delete the scratch repo; blocked on: the owner's GitHub login"
---

## What changed
Deploy retries run only before a deployment exists, a used retry shows a warning, a failed created deployment fails the job, and jobs have time limits. The owner approved these workflow edits on 2026-12-03.

## Evidence
Six scratch-repo cases and two discarded test runs are listed in the PR. The landing script's gate passed. Not tested: both time limits, the shared deploy lock, retry 1 failing after creation.
Review: "Verdict: changes (two M, no H)", claude-fable-5-2 high, full, one round. Both mediums fixed; the later commit is recorded in a PR comment.

## Rulings
Ruling: page_url being empty is used as the sign that no deployment exists; if wrong: a deploy that GitHub accepted but reported as an error is tried again.
Ruling: GitHub reports deploy status per commit, so redeploying the same commit may read as success early; left as is because it predates this change; if wrong: a failed repeat deploy of the same commit could look green.
