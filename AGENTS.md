# Design-pass contract — aemo-generator-credit-dashboard

Read this before touching anything. The design brief (`BRIEF.md`) says *what* to build; this says how
work here is allowed to happen.

<!-- BEGIN agent-contracts:family -->
<!-- source: family/AGENTS.family.md sha256:5e372e1b345a — edit in cutout-z/agent-contracts, not here -->
## Family conventions (every repo, every agent)

*Generated from `agent-contracts/family/AGENTS.family.md`; edit it there, never here (a drift check
reports local edits).* These apply to every agent, whatever app drives it. Where this repo's own rules
are stricter, they win. Machine-specific conventions are in the owner's private contract, which reaches
agents through their user-level instructions where a harness supports it.

### Branches, concurrency, cleanup

- Work in a working clone, on a branch, never in a live or serving checkout: an edit there goes out
  unreviewed. Merge to `main` only if this repo's contract says the agent may; otherwise push the branch
  and hand back for review.
- Other agents may be working here right now. Fetch before you act. If a branch moved unexpectedly, or
  files you didn't touch changed, stop and report rather than reconcile.
- Use a worktree for parallel work, except from a live checkout (a worktree writes into its `.git`): use a
  separate clone there. At session end, remove the worktrees you created and leave each checkout on the
  branch it was on when you arrived.
- Push every branch you want kept.

### Instructions and automation

- **`AGENTS.md` is the only instruction file.** `CLAUDE.md` and other harness files hold a comment line
  and `@AGENTS.md` (the drift check enforces it), so every harness reads the same rules.
- **Every automation and rule you depend on lives in this repo** (scripts, `AGENTS.md`) or the owner's
  scheduler. Hooks, slash commands, plugins and app-scheduled tasks may speed things up, but the harness or
  app may be swapped.
- **Name the tier, not the model.** Briefs, skills and procedures say a tier and an effort (0 mechanical,
  1 routine, 2 standard, 3 hard or review, 4 vision); `agent-contracts/tiers.yaml` maps tiers to models.
- **A job, script or scheduled task that uses a model asks for a tier through the shared route**
  (mac-ops `llm_backend` or `agent_runner`; off the Mac, the generated `models.json` loader), never a model
  id or provider SDK of its own, **and its registry entry (mac-ops `config/provider-consumers.json`) is live
  on mac-ops `main` before it lands** (a mac-ops change carries its own entry). Model ids live only in `agent-contracts/tiers.yaml`.
- **A fact other agents need goes where they load it**: this repo's `AGENTS.md` Facts, with source and
  date; one that applies across repos is proposed for the shared facts block in your handback.

### Standing permissions and the owner's decisions

The owner's instruction in a session covers that action only, not similar later ones. A standing
permission recorded in a repo contract (e.g. "the agent merges to `main` once `check.sh` is green")
counts only for the actions and agents it names, in that repo, as the text stands on `origin/main` when
you start. It never covers adding, widening or rewording a standing permission, any other change to
`AGENTS.md` or this block, or widening a harness's permissions: each needs the owner's yes in the current
session.

One kind of change needs no yes: outside the stamped blocks, correcting a statement of fact in
`AGENTS.md`, a README or any doc (a count, path, name, version, file layout, deploy trigger, what code does
today) to match what you checked by running or reading the code or live state, with that check in the
commit message. Make it whenever you find the mismatch (owner's ruling, 2026-12-06). It doesn't cover a
line describing an instrument (a gate, test or verify step) or a scheduled job's timing, which changes
with the instrument or job, nor a sentence saying what an agent, tool or check does or may do: that is a
rule, even when it reads as a fact.

**Fix on sight.** A defect you notice that one small commit fixes (a stale fact, a typo, a broken link)
goes into your change, before its review, and lands the way its kind of change lands. When it needs the
owner's yes, raise it in the same turn. Being outside the task is a reason to ask, never a disposition.
An instrument you find wrong is the exception: say so and leave it.

The owner wants to decide, not approve. Finish the work, and land and roll it out yourself where the
private contract or repo contract allows; bring the owner only a **decision** (materially different
outcomes, taste, or a scope change), with options and your pick, where the private contract says he reads
decisions (with none, a question in your reply). Carry on with what doesn't depend on it; never choose a
default for a decision you raised. Without the private contract, push the branch and hand back.

These keep a condition however the work lands; name each one you touch in the handback:

- **Publishing** (`main` on a published repo, Pages, public data files) lands only through the landing
  script with a reviewer's verdict on record.
- **Data and ETL** (data files, pipeline code, data contracts: columns, keys, paths, schemas) lands only
  with a reviewer's verdict on record, quoted from the review that ran. Other lanes and repos read them
  and break silently.
- **The instruments** (`check.sh`, guard tests, audit and verify scripts): never weaken one to make
  something pass. If one is wrong, say so and leave it.
- **Another agent's state** (its memory, config or notes, and the vault notes agents are generated from):
  the owner says which any agent may change without asking; the rest wait for his yes. Commit where the
  owning agent can see it, and edit the source, not a generated copy.
- **Backups and the owner's media**: never touched by any agent, nor a target of a cleanup, sync or delete.
- **Scheduled jobs and services** change through the rollout script where one covers them; any other
  waits for the owner.

Never read, quote or commit secrets (`.env`, auth files, keys, tokens).

### Verification standard

- A change is done when you have seen the evidence yourself, this turn: run the command that proves it and
  read its full output and exit code (tests: exact counts, failures named, pre-existing failures shown on
  `main`; UI: a real browser render, or a plain statement that it wasn't rendered and why). Adapted from
  obra/superpowers `verification-before-completion`.
- For a fix, show its test fails with the fix reverted and passes with it applied. Run the reverted side in
  a scratch worktree at the base commit with only the new test copied in, leaving your working copy as it is
  (a file swapped behind the edit tool fails its next write).
- Re-run or read evidence yourself rather than relaying another agent's numbers.
- Run the repo's **verify recipe** (the end-to-end check its `AGENTS.md` names) before calling a change
  done. With none, put the steps you used in the handback as a proposed recipe.
- Three fix attempts on the same failing check is the limit, unless a narrower one applies. (A diagnostic
  probe isn't an attempt.) Then stop and bring the owner a decision with options, your pick, the failing
  output and what each attempt changed.
- A flaky test is a defect to report: re-run it and report every run, green and red, on the base and on your
  change; one that flakes only with your change is your failure. Trace the cause: in the code under test,
  fix it; in the test, it is an instrument found wrong (say so, record it). A flake shown on the base doesn't
  block your change. Never add a retry, sleep or skip to hide it.

### Attribution and handback

- **Every commit names its agent** in a trailer: `Co-Authored-By: <Agent> <model> <email>`, e.g.
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. `<Agent>` is one word (`Claude`, `Codex`, …),
  `<model>` has no provider prefix; the email is `noreply@anthropic.com` for Claude,
  `noreply@nousresearch.com` for Hermes, `<agent>@agents.invalid` for any other.
- **Commit with the repo's configured identity.** Never set `user.name` or `user.email` or pass `--author`:
  author fields are published.
- **End every piece of work with a handback note**, the durable record. Use the repo's own path and branch
  convention if it has one; otherwise `handbacks/<YYYY-MM-DD>-<topic>.md`. On a repo whose `main` is
  published (public, or deploys a site from `main`), commit the note on its own branch,
  `handback/<your-branch>`, push it and never merge or delete it; on a public repo keep it free of private
  details. Frontmatter, above any repo template:

  ```yaml
  ---
  project: <project name as on the owner's dashboard>
  agent: <the trailer's Agent, lowercase: claude, codex, hermes, …>
  branch: <branch>
  pr: <owner/repo#number, one per PR; or none>
  status: <one line>
  closes: []                      # dashboard To-Do ids (c + 16 hex) this work finishes
  noticed:                        # everything seen and not finished; [] when nothing was
    - "<item> -> done: <evidence>"
    - "<item> -> tracked: <where it will be picked up>"
    - "<item> -> decision: <the card>"          # `-> card:` means the same
    - "<item> -> blocked: <what blocks it>"
  outstanding:                    # only decisions and items blocked outside the session
    - "decision: <the choice, where the card is>"
    - "to-do [mac-local] <item>; blocked on: <what>"   # the words `blocked on:` literally; [mac-local] = the owner's hands or login
  ---
  ```

  The drift scan flags a `noticed:` item without one of the four dispositions and an `outstanding:` item
  with no blocker. Then cover what changed, the evidence, what's left, and any decision the brief didn't
  cover.
- **A finished To-Do closes with the work.** Name its id (`GET /api/capture` lists the open ones) as a line
  `Closes To-Do: <id>` in the PR body and in `closes:`; the landing script closes it on merge. With no PR,
  close it yourself (`POST /api/capture/<id>/close` with an `X-Requested-With` header). A To-Do the work
  only mentions stays open.
<!-- END agent-contracts:family -->

<!-- BEGIN agent-contracts:aemo-facts -->
<!-- source: facts/AEMO-FACTS.md sha256:e81fc8610057 — edit in cutout-z/agent-contracts, not here -->
## AEMO shared facts — every agent, every repo

Cross-repo AEMO domain facts, stamped into each AEMO repo's `AGENTS.md` from
`agent-contracts/facts/AEMO-FACTS.md` (edit there only). A fact here overrides anything remembered or
re-derived: one repo's finding must reach the others (the battery-MLF lesson, 2026-10-05). Add a fact
with its date and source; supersede in place (`~~SUPERSEDED~~ <date> <reason>`).

**Read beside it** (in the `cutout-z/agent-contracts` checkout on `main`): for a logic pass,
`facts/aemo-logic-pass.md`; to pull NEMWEB, MMSDM or nemosis data, `facts/nem-market-data.md`; for an ETL
publish or health failure, `docs/data-pipeline-safety.md`.

| Fact | Detail | Verified | Source |
|---|---|---|---|
| TLF orientation | `TRANSMISSIONLOSSFACTOR` = **Import** MLF; `SECONDARY_TLF` = **Export** MLF for BIDIRECTIONAL (battery) units. A battery's export MLF comes from `SECONDARY_TLF`, never `TRANSMISSIONLOSSFACTOR`. Confirmed 51/51 differing batteries against AEMO's 2026-27 workbook. The MLF Tracker used the import factor for FY24-25/FY25-26 battery export values until fix `dbaf6f7` (2026-10-05); downstream battery revenue was restated (~−$13.1M across 26 batteries' months) after the fix. | 2026-10-05 | AEMO 2026-27 MLF workbook; `cutout-z/aemo-generator-credit-dashboard`: `audits/Logic Pass Rollout 2026-10-05.md` |
| FCAS regime | FCAS causer-pays contribution factors are DEAD — replaced by the Frequency Performance Payment (FPP) on 8 June 2025 (5-minute contribution factors on NEMWEB). Never recommend or resurrect causer-pays factor tracking; FPP cost-allocation factors per DUID are the future extension. | 2026-09-01 | AEMO/NEMWEB; credit repo `docs/FUTURE_DATA_SOURCES.md` |
<!-- END agent-contracts:aemo-facts -->

## The five hard rules

1. **Work on a branch, never on `main`.** A design pass gets its own branch (`design/<month>`).
   `main` is published to the public GitHub Pages site and is what the data lane pushes to.
2. **Never touch the data or the pipeline.** `docs/data/**`, `src/**`, `deploy/**`, `.github/**`,
   `data/**` are off limits. This pass changes presentation only.
3. **Never invent data.** Every figure on screen traces to a file in `docs/data/`. No mock arrays in
   the page, no placeholder numbers, no "for now" sample series. An empty panel is a state, not a gap
   to fill (see the `state` pattern).
4. **Verify in a browser, not by grep.** A change is done when a real browser renders it with real
   data: element present, height > 0, content non-empty. An HTTP 200 on the HTML file proves nothing.
5. **Keep the tests green.** The suite is `tests/` (`pytest -q`). Many of its files read
   `docs/index.html`; three find its panels by id — see *Pitfalls*. If a change breaks one, the change or the test
   is wrong, deliberately: say which in the commit message.

   **Baseline on a fresh clone (2026-11-17, `c7266df49` less one duplicate region-filter test; Mac anaconda:
   nemosis 3.8.1, pandas 2.3.3, pyarrow 23): `595 passed, 12 failed, 3 skipped, 10 errors`.** All 22
   non-passes are in `tests/test_outputs.py`: a `FileNotFoundError` on generated data that git ignores
   (`data/**`), which only exists on the lane machine. That is environmental, not a regression. The
   lane runs the versions pinned in `requirements.txt` (pandas 3, pyarrow 24). `docs/data/processed-cache/**`
   is *tracked*, by design (`src/processed_cache.py`: a cold runner restores from it). Your bar: the
   595 keep passing and you add no new failure.

## Facts

| | |
|---|---|
| What it is | One static page — `docs/index.html` (one inline `<style>`; a small theme `<script>` in `<head>` and the main inline `<script>` in `<body>`), plus the portfolio combiner `assets/js/portfolio.js` |
| Served by | **GitHub Pages from `docs/` on `main`** — public, no server, no login, no build step at deploy |
| Stack | Plotly **2.35.2** (CDN), SheetJS **0.20.3** (CDN, XLSX export), Tailwind **v3.4.17 standalone** (compiled CSS, committed) |
| Shared sidebar | `docs/index.html` loads `https://cutout-z.github.io/aemo-dashboards/nav.js` (repo `cutout-z/aemo-dashboards`, added 2026-10-10): the sidebar and phone top bar every AEMO dashboard shares. It changes there, not here, and a change there reaches this page with no PR here. It pads `body` by 232px at 1024px and wider, so check layout changes at that width. Keep the tag plain (not `defer`) at the end of `<head>` |
| Data | `docs/data/**` — generator JSONs (one per unit, plus station files), offer curves (`offer_curves/`) + market/quarterly/FCAS/outage/reference files |
| Presentation entry point | `docs/index.html` → `assets/css/tailwind.src.css` (tokens) → `docs/assets/app.css` (compiled) |
| Chart colours | `assets/js/chart-tokens.js` (reads the CSS variables) → published to `docs/assets/js/chart-tokens.js` by `./scripts/build-css.sh` |
| Deep links | selection is by URL hash: `#<DUID>` (e.g. `#CLRKCWF1`, raw, not URI-encoded: `#TARONG#1` works, `#TARONG%231` and `#/<DUID>` do not) — every unit in the search index is directly addressable. A portfolio is `#portfolio=<DUID>,<DUID>,…` (each DUID URI-encoded; `Portfolio.parseHash` in `assets/js/portfolio.js` reads it before the unit hash). The link carries the members only: a portfolio's name stays in the viewer's browser (localStorage `gcd:portfolios`), and the pipeline publishes nothing portfolio-specific (#21, 2026-10-28) |
| Themes | dark default; the app-bar toggle flips to light and is remembered per viewer (localStorage); `?theme=light` / `?theme=dark` forces one (screenshots, shared links). A flip redraws the charts from the tokens. `tests/test_design_assets.py` fails on any literal colour in the page |
| Data lane | `deploy/run-update.sh` on the NAS writes **`docs/data/**` only** |
| Export | CSV + XLSX are client-side (SheetJS). Keep them working; they are used. |

**The lane never writes `docs/index.html`** — that is a recorded owner decision (`src/config.py`,
`src/aer_qa.py` both state it). Your work on the page cannot be clobbered by the daily run, and you
must not start writing data into `docs/data/` either.

## Local preview

```bash
# GitHub Pages equivalent (serves docs/ as the site root — this is the one that matters)
cd <repo>/docs && /opt/anaconda3/bin/python3 -m http.server 9350 --bind 127.0.0.1
# open http://127.0.0.1:9350/  then  http://127.0.0.1:9350/#ADPBA1

# design/ pages (the proof page, anything unpublished)
cd <repo> && /opt/anaconda3/bin/python3 -m http.server 9351 --bind 127.0.0.1
# open http://127.0.0.1:9351/design/tokens.html
```

Screenshot and verify with **Playwright** — cloud browsers cannot reach `127.0.0.1`.
`design/screens/before-*.png` are the pass baseline (`before-empty`, `before-top`, `before-mid`,
`before-low`, `before-foot`, `before-phone`); deliver `after-*.png` at the same scroll positions.

**Screenshots never go in `docs/`** — that tree is the published site. Design evidence lives in
`design/`, alongside the proof page.

**Run the checker, not your eyes:**

```bash
cd <repo> && /opt/anaconda3/bin/python3 scripts/verify-design.py --dashboard ADPBA1
```

And the interactions a design pass must not lose (search, filters, period, fullscreen, CSV/XLSX,
axis drag on both axes, deep links, duration switch, offer-day select, reorder, resize, phone scroll):

```bash
cd <repo> && /opt/anaconda3/bin/python3 scripts/verify-interactions.py
```

`verify-design.py` writes nothing by default. Add `--screens` to write the evidence screenshots
(`design/screens/tokens-proof-*.png`, `after-<DUID>-*.png`) — do that when you mean to commit them.

It catches the three failures that are invisible in a diff — a component class Tailwind purged, a chart
created inside a hidden panel (0px), a chart still on hard-coded colours instead of the tokens — plus
theme-flip breakage. Exit code 1 means something is wrong; it must be 0 before you report.

## Pitfalls

- **Plotly renders 0px inside a hidden panel.** Always pass an explicit height
  (`ChartTokens.HEIGHTS`), and re-layout on reveal if a panel starts collapsed.
- **`initAxisRangeDrag()`** in `docs/index.html` is a hand-written capture-phase axis-drag handler
  (grab an axis to scale the range; it preserves box-zoom, wheel and double-click reset). It is
  load-bearing for how this page is used — if you restructure the charts, keep it working.
- **Three tests find the page's panels by id**: `tests/test_offer_curve_panel.py` asserts
  `#offerCurveWrap` and `#offersBox` each sit directly in `#panelOffers` and neither inside `#panelFCAS`;
  `tests/test_curtailment_copy.py` reads from `#panelEconCurtailment` to `#chartEconCurtailment`, and
  `tests/test_spread_day_basis.py` from `#panelMarketSpread` to `#spreadDuration`. Renaming those ids
  breaks the build, on purpose. No test reads the region filter or checks the page for an AER panel:
  `tests/test_aer_qa.py` checks only that the AER QA lane writes nothing but `aer_qa.json` into a
  temporary docs dir.
- **Tailwind purges unused component classes.** After adding classes, run `./scripts/build-css.sh` and
  commit `docs/assets/app.css`, or the styling silently does nothing. The same script republishes
  `chart-tokens.js` and `portfolio.js`; edit the source in `assets/js/`, never the copy in `docs/assets/js/`.
- **Preflight is off** (`tailwind.config.js`) so the existing inline styles keep working. Forgetting to
  turn it on at the end means the page keeps two competing resets — the brief's step 1 covers this.
- **`BIDPEROFFER_D` `BANDAVAIL` tranches are incremental** (each band adds MW to the one before): a bid stack
  needs a running sum, and treating them as cumulative gives impossible decreasing stacks.
- **DUIDs can contain `/` and `#`** (`W/HOE#1`, `TARONG#1`): never use a raw DUID as a filename. Generator and
  offer-curve files share one injective name, `_safe_filename` (`src/generate_json.py`), published as index.json's
  `file`; `docs/index.html` fetches both by that key, URI-encoded (`offerCurveUrl`).
- **Same-region FCAS blocks are regional averages, not duplicates** (`"scope": "regional_average"`); don't
  re-flag two DUIDs in one region for identical FCAS figures.
- **nemosis brings only its default columns** (`nemosis.defaults.table_columns[<table>]`): asking for
  any other column never brings it, and deleting the cached parquet does not help. BIDPEROFFER_D has no
  `VERSIONNO` and needs none: one row per (DUID, BIDTYPE, DIRECTION, interval) (NAS check 2026-10-22).
  Check the defaults before adding a column; `tests/test_bidperoffer_columns.py` pins BIDPEROFFER_D.

## Working alongside Hermes

Hermes owns the design copy prep, the mirrors/verification, and the brief you are executing. The
branch is the boundary: two agents editing the same *files* on different branches is fine; on the same
branch it is not. If you need a data file that does not exist, stop and say so — do not synthesise it.

## Finishing a design pass (the handback)

- [ ] Working tree clean; all work committed **on the branch**.
- [ ] `pytest -q` run, result stated (counts, and any failure named).
- [ ] `scripts/verify-design.py --dashboard ADPBA1` and `scripts/verify-interactions.py` both exit 0.
- [ ] `./scripts/build-css.sh` run after the last class change; `docs/assets/app.css` and
      `docs/assets/js/*.js` committed.
- [ ] Screenshots for every surface you changed, at desktop and phone width, in `design/screens/`
      (never `docs/` — that is the published site).
- [ ] Presentation-only: `git diff --stat main` shows no `docs/data/**`, `src/**` or `deploy/**`.
- [ ] A short report: surfaces changed of the ones that exist, what you did not get to, and anything
      you had to decide that the brief did not cover.

If you run out of time mid-change: commit what works, leave the branch pushed, and say plainly what is
half-done. A half-migrated panel that is labelled is worth more than a clean-looking one that is not.
