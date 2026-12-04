# Handback: credit-bands-filenames (2026-12-04)

PR: cutout-z/aemo-generator-credit-dashboard#41, merged b6b6bfb. Review: claude-fable-5-2, effort high, full, round 1 (see the PR's review-record comment).

## Done
Zero-width offer-curve bands skipped; generator file names percent-encode / # \ % (injective); page fetches with encodeURIComponent.

## Verified
Gate OK (650 passed, 2 skipped). Red: 6 fail with the fix reverted. Browser: temp docs copy with the six renamed files, all six units load (HTTP 200, 10 charts, no page errors).

## noticed:
- L1: a reverted page cannot read the new %-names until the next lane run (tracked: OPEN_LOOPS "Agent backlog batch 1 review leftovers")
- L2-L6: test gaps (docstring, narrow page guard, hypothesis-only skip in the lane, strict band property, no special-name generate_all test) (tracked: same loop)
- L9: the encodeURIComponent rule belongs in AGENTS.md; a rule, so it needs the owner's yes (tracked: same loop)
- offer_curves file naming has the same collision shape (tracked: OPEN_LOOPS 2d item (2))
- first lane build after merge is the check that a literal % file name deploys on Pages (tracked: same loop)

## outstanding:
- none
