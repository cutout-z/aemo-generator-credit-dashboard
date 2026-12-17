# aemo-generator-credit-dashboard — repo contract

A public, static dashboard of credit metrics for NEM generators (generation, revenue, capacity factor,
curtailment, MLF, price capture, FCAS, offers, constraints), and the Python pipeline that builds its data
from AEMO's public files. Two kinds of work happen here, with different rules: **presentation**
(`docs/index.html`, `assets/`, `design/`) and the **pipeline** (`src/`, `deploy/`, `tests/`).
`README.md` documents the data sources and methods; this file says how work here is allowed to happen.

<!-- BEGIN agent-contracts:family -->
<!-- source: family/AGENTS.family.md sha256:987e068d9f94 — edit in cutout-z/agent-contracts, not here -->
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

## Rules for every change

1. **Work on a branch, never on `main`.** `main` is the public GitHub Pages site and is what the data
   lane pushes to. A design pass gets its own branch (`design/<month>`).
2. **Only the data lane writes `docs/data/**`.** A PR never commits regenerated `docs/data/**`. Running
   the pipeline locally rewrites it, so restore it before you commit
   (`git checkout -- docs/data` and `git clean -n docs/data`, then `-f`). `data/` is the local cache and
   gitignored; `docs/data/processed-cache/**` is tracked by design (`src/processed_cache.py`: a cold
   runner and the gate restore `data/` from it).
3. **The lane never writes `docs/index.html`**, a recorded owner decision: `deploy/run-update.sh` stages
   `docs/data/` only, and `src/config.py` and `src/aer_qa.py` record the 2026-09-19 ruling that the AER QA
   lane changes no page. Page work cannot be clobbered by a run; data never goes into the page.
4. **Never invent data.** Every figure on screen traces to a file in `docs/data/`. No mock arrays, no
   placeholder numbers, no "for now" sample series. An empty panel is a state, not a gap to fill.
5. **Verify in a browser, not by grep.** A UI change is done when a real browser renders it with real
   data: element present, height > 0, content non-empty. An HTTP 200 on the HTML file proves nothing.
6. **`bash scripts/gate.sh` is the bar** (§ Gates). If a change breaks a test, the change or the test is
   wrong, deliberately: say which in the commit message.

## Gates and their baseline

`bash scripts/gate.sh` is the merge gate; the landing script runs it on the PR merged onto `main`. It
restores `data/` from the processed cache, builds `.venv/gate` from `requirements.txt` (the versions the
lane runs), then runs three legs and prints `gate: OK` only when all pass:

- `pytest` on `tests/` in that venv;
- `scripts/verify-design.py` (the proof page and `#ADPBA1` in a real browser);
- `scripts/verify-interactions.py` (search, filters, period, fullscreen, CSV/XLSX, axis drag on both
  axes, deep links, duration switch, offer-day select, reorder, resize, phone scroll).

The browser legs run under the base `python3`, which needs Playwright and its Chromium. The gate needs
the network (pinned wheels, the CDN scripts, the shared sidebar).

**Baseline, `origin/main` `bf9721cce`, 2026-12-17: pytest `654 passed, 2 skipped`; both verify scripts
exit 0; `gate: OK`.** Your bar is no new failure. A bare `pytest` in a clone with no `data/` gives
`13 failed, 634 passed, 2 skipped, 7 errors`, every non-pass in `tests/test_outputs.py` or
`tests/test_s311_mlf_provenance.py` reading the missing `data/`: that is the environment, so run the gate
instead of reporting them.

## Presentation

| | |
|---|---|
| What it is | One static page, `docs/index.html` (one inline `<style>`; a small theme `<script>` in `<head>` and the main inline `<script>` in `<body>`), plus the portfolio combiner `assets/js/portfolio.js` |
| Served by | **GitHub Pages from `docs/` on `main`**: public, no server, no login, no build step at deploy. Everything must work as plain files a browser loads; interactivity is client-side only |
| Stack | Plotly **2.35.2** (CDN), SheetJS **0.20.3** (CDN, XLSX export), Tailwind **v3.4.17 standalone** (compiled CSS, committed) |
| Shared sidebar | `docs/index.html` loads `https://cutout-z.github.io/aemo-dashboards/nav.js` (repo `cutout-z/aemo-dashboards`, added 2026-10-10): the sidebar and phone top bar every AEMO dashboard shares. It changes there, not here, and a change there reaches this page with no PR here. It pads `body` by 232px at 1024px and wider, so check layout changes at that width. Keep the tag plain (not `defer`) at the end of `<head>` |
| Design language | `assets/css/tailwind.src.css` holds the tokens (surfaces, text, status colours, radii, shadows, two themes) and is the only file with literal colours. `design/design-tokens.md` has the rules; `design/tokens.html` renders every component class live. Colour belongs to an entity, never a series index; status is never colour alone (dot **and** word); `--faint` is the floor for 12px text; every chart has an explicit height |
| Entry points | `docs/index.html` → `assets/css/tailwind.src.css` → `docs/assets/app.css` (compiled; never inline it back). Chart colours: `assets/js/chart-tokens.js` (reads the CSS variables), published to `docs/assets/js/` by `./scripts/build-css.sh` |
| Deep links | selection is by URL hash: `#<DUID>` (e.g. `#CLRKCWF1`, raw, not URI-encoded: `#TARONG#1` works, `#TARONG%231` and `#/<DUID>` do not), so every unit in the search index is addressable. A portfolio is `#portfolio=<DUID>,<DUID>,…` (each DUID URI-encoded; `Portfolio.parseHash` in `assets/js/portfolio.js` reads it before the unit hash). The link carries the members only: a portfolio's name stays in the viewer's browser (localStorage `gcd:portfolios`), and the pipeline publishes nothing portfolio-specific (#21, 2026-10-28) |
| Themes | dark default; the app-bar toggle flips to light and is remembered per viewer (localStorage); `?theme=light` / `?theme=dark` forces one (screenshots, shared links). A flip redraws the charts from the tokens. `tests/test_design_assets.py` fails on any literal colour in the page |
| Export | CSV + XLSX are client-side (SheetJS). Keep them working; they are used |

**Preview and screenshots.** Serve `docs/` as the site root, as Pages does:
`python3 -m http.server 9350 --bind 127.0.0.1 -d docs`, then open `http://127.0.0.1:9350/#ADPBA1`
(serve the repo root for `design/tokens.html`). Screenshot with Playwright: cloud browsers cannot reach
`127.0.0.1`. **Screenshots never go in `docs/`**, the published site: evidence lives in `design/screens/`
(`verify-design.py --screens` writes `tokens-proof-*.png` and `after-<DUID>-*.png` there).
`verify-design.py` catches what a diff hides: a component class Tailwind purged, a chart created inside a
hidden panel (0px), a chart on hard-coded colours, theme-flip breakage.

**Presentation pitfalls**

- **Plotly renders 0px inside a hidden panel.** Always pass an explicit height (`ChartTokens.HEIGHTS`), and
  re-layout on reveal if a panel starts collapsed.
- **`initAxisRangeDrag()`** in `docs/index.html` is a hand-written capture-phase axis-drag handler (grab an
  axis to scale the range; it preserves box-zoom, wheel and double-click reset). It is load-bearing for how
  this page is used: if you restructure the charts, keep it working.
- **Three tests find the page's panels by id**: `tests/test_offer_curve_panel.py` asserts `#offerCurveWrap`
  and `#offersBox` each sit directly in `#panelOffers` and neither inside `#panelFCAS`;
  `tests/test_curtailment_copy.py` reads from `#panelEconCurtailment` to `#chartEconCurtailment`, and
  `tests/test_spread_day_basis.py` from `#panelMarketSpread` to `#spreadDuration`. Renaming those ids breaks
  the build, on purpose.
- **Tailwind purges unused classes.** After adding classes, run `./scripts/build-css.sh` and commit
  `docs/assets/app.css`, or the styling silently does nothing. The same script republishes
  `chart-tokens.js` and `portfolio.js`; edit the source in `assets/js/`, never the copy in `docs/assets/js/`.

## Pipeline

`python -m src.main` builds `data/` (aggregates, gitignored) and `docs/data/**` (the published JSON, plus
`run_status.json`, the run manifest); `README.md` § Running Locally lists its flags. Scheduled lanes on the
owner's NAS runner run `deploy/run-update.sh` with per-lane `PIPELINE_ARGS` (the table is in
`deploy/README.md`); the daily lane uses `--months-back 2 --refresh-mlf --skip-constraints`. A run pulls
`main`, runs the pipeline, runs `pytest tests/`, and commits and pushes `docs/data/` only when it changed
and the tests passed. A run that fails publishes nothing: the published copy keeps the last run that passed.

To check a pipeline change against real data, run the pipeline with the lane's arguments, then
`.venv/gate/bin/python -m pytest tests/` on its output, then restore `docs/data` (rule 2).
`docs/data/**` and `run_status.json` are a data contract: readers outside this repo parse them.

**Pipeline pitfalls**

- **`BIDPEROFFER_D` `BANDAVAIL` tranches are incremental** (each band adds MW to the one before): a bid stack
  needs a running sum, and treating them as cumulative gives impossible decreasing stacks.
- **DUIDs can contain `/` and `#`** (`W/HOE#1`, `TARONG#1`): never use a raw DUID as a filename. Generator and
  offer-curve files share one injective name, `_safe_filename` (`src/generate_json.py`), published as
  index.json's `file`; `docs/index.html` fetches both by that key, URI-encoded (`offerCurveUrl`).
- **Same-region FCAS blocks are regional averages, not duplicates** (`"scope": "regional_average"`); don't
  re-flag two DUIDs in one region for identical FCAS figures.
- **nemosis brings only its default columns** (`nemosis.defaults.table_columns[<table>]`): asking for any
  other column never brings it, and deleting the cached parquet does not help. BIDPEROFFER_D has no
  `VERSIONNO` and needs none: one row per (DUID, BIDTYPE, DIRECTION, interval) (NAS check 2026-10-22).
  Check the defaults before adding a column; `tests/test_bidperoffer_columns.py` pins BIDPEROFFER_D.
- **A capacity factor above its bound is a registration question first.** Correct a wrong registered
  capacity in `config.CAPACITY_OVERRIDES` with the evidence (`README.md` § Capacity Factor > 1.0 and
  Registration Overrides); never raise a bound or exempt a unit in a test.

## Publishing

- **GitHub Pages serves `docs/` on `main`.** `.github/workflows/deploy-pages.yml` deploys on every push to
  `docs/**`, so a merged page change and a lane data commit both go live within minutes.
- **Who writes what on `main`:** code, page and docs through PRs (the family block's publishing and
  data-and-ETL conditions apply); `docs/data/**` only through the lane's own commits.
- `.github/workflows/monthly-update.yml` is a manual (`workflow_dispatch`) pipeline run; its last runs, on
  2026-05-10 and 2026-05-11, failed or were cancelled, so it is no tested fallback.

## Public repo

Everything here is public: files, commit messages, PR text, handback branches, screenshots. Name no
private repo, host, home path, account or person; write "the owner" and "the NAS runner". The family
block's rules on secrets and commit identity apply in full.

## Finishing a change (the handback)

- [ ] Working tree clean; all work committed **on the branch**.
- [ ] `bash scripts/gate.sh` run, result stated (counts, and any failure named), against the baseline.
- [ ] `./scripts/build-css.sh` run after the last class change; `docs/assets/app.css` and
      `docs/assets/js/*.js` committed.
- [ ] For a UI change: screenshots of every surface you changed, at desktop and phone width (in
      `design/screens/` when committed, never `docs/`).
- [ ] `git diff --stat origin/main` shows no `docs/data/**`.
- [ ] A short report: what changed, what you did not get to, and anything you had to decide that no
      rule covered.

If you run out of time mid-change: commit what works, leave the branch pushed, and say plainly what is
half-done. A half-migrated panel that is labelled is worth more than a clean-looking one that is not.
