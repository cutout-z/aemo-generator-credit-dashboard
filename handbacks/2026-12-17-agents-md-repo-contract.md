---
project: AEMO Generator Credit dashboard
agent: claude
branch: docs/agents-md-repo-contract
pr: cutout-z/aemo-generator-credit-dashboard#48
status: PR #48 open at f3d897dde (review round 1 answered, main with #46 merged in, check_stamps ok, gate OK); not merged, needs the owner's read
closes: []
noticed:
  - "AGENTS.md was 23,312 bytes, over the 23,000 stamp cap -> done: 20,888 bytes, check_stamps ok"
  - "monthly-update.yml commits docs/data and pushes main outside PRs; its last runs (2026-05-10, 05-11) failed or were cancelled -> done: named in AGENTS.md § Publishing; a run needs the owner's yes"
  - "BRIEF.md named a private path -> done: replaced with 'the owner's reference gallery (private)'"
outstanding:
  - "decision: whether the rewritten contract's changed rules stand (tree ban lifted, UI-only browser rule, full refresh needs a per-run yes); blocked on: the owner's read of PR #48"
---

# AGENTS.md: from design-pass contract to repo contract

PR #48. The kept/changed/moved/dropped table for every part of the old file is in the PR body.

## Evidence

- check_stamps.py at f3d897dde: ok, family=ok, aemo-facts=ok, pointer=import. AGENTS.md 20,888 bytes; stamped blocks byte-identical.
- Gate on the branch with main (d6c217e) merged in: 685 passed, 2 skipped; verify-design and verify-interactions pass; gate OK. No test reads AGENTS.md.

## Rulings

- Ruling: the page reference went to design/page-reference.md, not docs/, because docs/ is the published Pages root and deploy-pages.yml deploys on every push to docs/**; if wrong: one file to move.
- Ruling: BRIEF.md is kept and marked finished, not deleted, because tailwind.config.js, scripts/verify-interactions.py and docs/index.html cite its steps; if wrong: a stale file stays, labelled.
