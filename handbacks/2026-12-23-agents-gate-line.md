---
project: aemo-generator-credit-dashboard
agent: antigravity
branch: docs/agents-gate-line
pr: cutout-z/aemo-generator-credit-dashboard#55
status: merged 660f04b3db383fe6be7c3c47b64c183bee690f24
closes: []
noticed:
  - "verify-interactions.py offer-day select (2026-11-30 -> 2026-10-01) fails on origin/main (50f4de685) -> tracked: pre-existing failure on base, not caused by this docs-only PR"
  - "README.md line 203 still lists bare pytest -> tracked: outside the owner's AGENTS.md-only scope for this change"
outstanding: []
---

## What changed

`AGENTS.md` already named `bash scripts/gate.sh` in `## Rules for every change` and `## Gates`, but `## Gates` still stated that page-script tests skip without `node`. Updated that clause to match `scripts/gate.sh:92`, which fails setup (exit 2) when `node` is not on `PATH` so page-JS tests cannot skip.

Conditions touched: **Publishing** (`main` on a public repo; landed through the landing script with a reviewer's verdict on record). No `docs/data/**` touched.

## Evidence

- `bash scripts/gate.sh` on `origin/main` (`50f4de685`): `pytest` exit 0 (`864 passed, 2 skipped`), `verify-design.py` exit 0 (`all checks passed`), `verify-interactions.py` exit 1 (`18/19 interactions ok`, pre-existing `FAIL offer-day select 2026-11-30 -> 2026-10-01`).
- `bash scripts/gate.sh` on PR head (`f7aedccd1`): `pytest` exit 0 (`864 passed, 2 skipped`), `verify-design.py` exit 0 (`all checks passed`), `verify-interactions.py` exit 1 (`18/19 interactions ok`, identical pre-existing failure; no new failures).
- Review: `verdict: changes` — `gemini-4-carbon (fallback: claude-opus-5-5 out of allowance)`, high, full, round 1, head `f7aedccd1101f1dc0b64a1b111d35871efee4005`. Finding M1 (run gate on PR head) was closed by the head gate run posted on PR #55 before landing; finding L1 (line 91 -> 92 in PR description) was fixed in the PR body.

## What's left

Nothing.
