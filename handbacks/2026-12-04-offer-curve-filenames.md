# Handback: offer-curve-filenames (2026-12-04)

PR: cutout-z/aemo-generator-credit-dashboard#42. Review: claude-fable-5-2, effort high, full, round 1, "changes" (one M, no H); M1 fixed in 106118a (lead-checked).

## Done
Offer-curve files are named by _safe_filename (one rule with generator files); the page fetches through offerCurveUrl from index.json's file value; the writer prunes offer_curves/ (the next build deletes 6 old-name files and 68 stale ones for units not in the index; the review found nothing reads them).

## Verified
Gate OK on 106118a; red on main for the property, prune and page tests; Playwright on a renamed temp copy: TARONG#1 and W/HOE#1 offer-curve panels drew (HTTP 200).

## noticed:
- The panel is hidden for TARONG#1-4 and W/HOE#1-2 until the first run whose offer lane yields daily stacks; then load #W/HOE#1 on the live site (tracked: vault OPEN_LOOPS "Agent backlog batch 1 review leftovers", item (1))
- A partial run (one month failed) still reaches the prune; damage lasts one build (tracked: same loop)
- The AGENTS.md pitfall edit dropped the sentence "change both together" (now untrue: the page has no naming rule); a rule change, so the owner confirms (tracked: same loop)
- Nits: unused import in tests/test_offer_curve_filenames.py, four comments still say offer_curves/{DUID}.json, the hypothesis importorskip skips the whole new module in the lane (tracked: same loop)

## outstanding:
- none
