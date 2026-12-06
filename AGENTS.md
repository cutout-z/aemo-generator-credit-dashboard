# Design-pass contract — aemo-generator-credit-dashboard

Read this before touching anything. The design brief (`BRIEF.md`) says *what* to build; this says how
work here is allowed to happen.

<!-- BEGIN agent-contracts:family -->
<!-- source: family/AGENTS.family.md sha256:38f7d7ed6209 — edit in cutout-z/agent-contracts, not here -->
## Family conventions (every repo, every agent)

*Generated from `agent-contracts/family/AGENTS.family.md`. Edit it there, never here: a drift check
reports any local edit.* These apply to every agent (Hermes, Claude Code, Codex or any other),
whatever app drives it. Where this repo's own rules (above or below this block) are stricter, they
win. Machine-specific conventions (which checkout is which, the lane runtime, where memory lives)
are in the owner's private contract, which reaches agents through their user-level instructions
where a harness supports it.

### Branches, concurrency, cleanup

- Work in a working clone, on a branch, never in a live or serving checkout: a live checkout is what
  serves or publishes, so an edit there goes out unreviewed. Merge to `main` only if this repo's
  contract says the agent may; otherwise push the branch and hand back for review.
- Other agents may be working in this repo right now. Fetch before you act. If a branch moved
  unexpectedly, or files you didn't touch changed, stop and report rather than reconcile.
- Use a worktree for parallel work, not a second clone. The exception is a live checkout: use a
  separate clone, because adding a worktree writes into the live checkout's `.git`. At session end,
  remove the worktrees you created and leave each checkout on the branch it was on when you arrived:
  a leftover worktree pins its branch, and a checkout left on your branch changes what the next
  agent, or a server running from it, sees.
- Push every branch you want kept. An unpushed branch is one disk failure from gone.

### Instructions and automation

- **`AGENTS.md` is the only instruction file.** `CLAUDE.md`, or any other harness-specific file, holds
  just a comment line and `@AGENTS.md`. Other harnesses never read those files, so a rule or fact put
  there reaches only one agent.
- **Nothing you depend on lives only in one harness or app.** Hooks, slash commands, plugins, app
  quick actions and app-scheduled tasks may speed things up. The only copy of any automation or rule
  goes in this repo (scripts, `AGENTS.md`) or the owner's scheduler, because the harness or app may be
  swapped.
- **Name the tier, not the model.** Briefs, skills and procedures say a tier and an effort (tier 0
  mechanical, 1 routine, 2 standard, 3 hard or review, 4 vision); `agent-contracts/tiers.yaml` maps
  each tier to a model per harness. Models change often, so a name in a skill goes stale.
- **A fact other agents need goes where they load it**: this repo's `AGENTS.md` Facts, with source
  and date. If it applies across repos, propose it for the shared facts block in your handback. Your
  own memory or skills are invisible to the other agents.

### Standing permissions and the owner's decisions

The owner's instruction in the current session covers that action only, not similar later ones:
the yes was for what the owner saw, not for what follows. A repo contract may record a standing
permission (e.g. "the agent merges to `main` once `check.sh` is green"). It counts only for the
actions and the agents it names, only in the repo whose contract records it, and only as that text
stands on `origin/main` when you start. It never covers adding, widening or rewording a standing
permission, or any other change to `AGENTS.md` or this block: those need the owner's yes in the
current session, and so does any widening of a harness's permissions. One kind of change
needs no yes: outside the stamped blocks, correcting a statement of fact in `AGENTS.md`, a README or
any other doc (a count, a path, a name, a version, a file layout, a deploy trigger, what code does
today) to match what you checked by running or reading the code or the live state, with that check
in the commit message. A line describing an instrument (a gate, a test, a verify step) or a
scheduled job's timing stays outside this: it changes with the instrument or the job, the way that
kind of change lands. Make the correction whenever you find the mismatch, as part of your change or
a small one of its own; the owner ruled on 2026-12-06 that these fixes are always a yes, so they are
never a decision to raise. A sentence that says what an agent, a tool or a check does or may do is a
rule, even when it reads as a fact, and a rule needs the yes.

**Fix on sight.** A defect you notice while working that one small commit fixes (a stale fact, a
typo, a broken link) goes into the change you are making, before that change's review, and lands
the way its kind of change lands (below). When it needs the owner's yes, raise it in the same turn,
the way the owner's private contract says decisions reach them (with none, a question in your
reply). An instrument you find wrong is the exception: say so and leave it, as below. Being outside
the task or the approved edit is a reason to ask, never a disposition.

The owner wants to decide, not approve. Finish the work, land it and roll it out yourself where the
owner's private contract or the repo contract says you may, and bring the owner only a **decision**:
a choice between materially different outcomes, a matter of taste, or a scope change. Put each one
where the owner reads decisions (the private contract says where), with the options and your pick,
and carry on with everything that doesn't depend on it. Never choose a default for a decision you
raised: the work that depends on it waits. The owner's private contract names the landing and
rollout scripts; an agent without it pushes the branch and hands back, as "Branches" above says.

Some things keep a condition however the work is landed, and some stay the owner's. Name each one
you touch in the handback:

- **Publishing**: anything that changes what other people can see (`main` on a published repo,
  Pages, public data files) lands only through the landing script with a reviewer's verdict on
  record.
- **Data and ETL**: data files, pipeline code and data contracts (columns, keys, paths, schemas)
  land only with a reviewer's verdict on record (the landing script takes it, quoted from the review that ran, never written for the flag). Lanes, dashboards
  and other repos read them, and a change breaks them silently.
- **The instruments**: `check.sh`, guard tests, audit and verify scripts. They are how anyone,
  including you, knows a change works. Never weaken one to make something pass. If one is wrong,
  say so and leave it.
- **Another agent's state**: another agent's memory, config or notes, and the vault notes other
  agents are generated from. The owner says which of these any agent may change without asking; the
  rest wait for the owner's yes. The owning agent can't see your edit, so commit it where it's
  visible, and edit the source rather than a generated copy.
- **Backups and the owner's media**: never touched by any agent, and never a target of a cleanup,
  sync or delete.
- **Scheduled jobs and services** change through the rollout script where one covers them; a job the
  script doesn't know waits for the owner.

Never read, quote or commit secrets (`.env`, auth files, keys, tokens): repos, transcripts and
handback notes get copied and published.

### Verification standard

- A change is done when you have seen the evidence yourself, in this turn: name the command that
  proves it, run it, and read its full output and exit code (tests: exact counts, failures named,
  pre-existing failures shown to exist on `main`; UI: a real browser render, or a plain statement that
  it wasn't rendered and why). "Should work" is not a status (adapted from obra/superpowers
  `verification-before-completion`).
- For a fix, show its test fails with the fix reverted and passes with it applied; otherwise nothing
  shows the test exercises the fix. Run the reverted side in a scratch worktree at the base commit
  with only the new test copied in, and leave your working copy as it is: a file swapped behind the
  edit tool makes its next write fail with "File has been modified since read".
- Don't relay another agent's or subagent's numbers. Re-run or read the evidence yourself: a relayed
  number can't be traced, and you are the one signing the handback.
- A repo's **verify recipe** is the end-to-end check its `AGENTS.md` names: the steps that run the
  real app or pipeline and inspect the result. Run it before you call a change done. When a repo has
  none and you worked out how to run it, put those steps in the handback as a proposed recipe.
- Three fix attempts on the same failing check is the limit, unless a narrower one applies (a
  review's round cap). An attempt is a change made as the fix; a diagnostic probe is not one. When the
  third still fails, the cause isn't understood: stop fixing and bring the owner a decision, with
  options and your pick, the failing output and what each attempt changed (the private contract says
  where; with none, a question in your reply).
- A flaky test is a defect to report. Re-run it to show the flake and report every run, green and
  red, on the base as well as on your change: a test that flakes only with your change is your
  change's failure. Then trace the cause. In the code under test, it is a defect to fix like any
  other; in the test itself, it is an instrument found wrong: say so and record it where it will be
  picked up. A failure shown flaky on the base doesn't block your change. A retry, sleep or skip added
  to the code or config hides the failure from every later run.

### Attribution and handback

- **Every commit names its agent** in a trailer, so audits and the owner's digest can tell which agent
  made each change, whatever app drove it: `Co-Authored-By: <Agent> <model> <email>`, e.g.
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. `<Agent>` is one word (`Claude`,
  `Codex`, `Hermes`, …); `<model>` is the model name without a provider prefix (e.g. `Opus 5.5`,
  `deepseek-v4.1-flash`). The email goes in angle brackets: Claude `noreply@anthropic.com`, Hermes
  `noreply@nousresearch.com` (as in existing commits), any other agent `<agent>@agents.invalid`.
  Audits match the key case-insensitively and the first word of the value.
- **Commit with the repo's configured identity.** Never set or override `user.name` or `user.email`,
  and never pass `--author`: on a public repo, author fields are published.
- **End every piece of work with a handback note.** It is the durable record; app session lists and
  an agent's memory are not, and both may be swapped. Use the repo's own path and branch convention
  if it has one; it wins, including whether notes merge. Otherwise use
  `handbacks/<YYYY-MM-DD>-<topic>.md`. On a repo whose `main` is published (a public repo, or one that
  deploys or builds a site from `main`), commit the note on its own branch, `handback/<your-branch>`:
  push it, and never merge or delete it, so the record survives the work branch's merge without
  landing on `main`. On a public repo every pushed branch is public too, so keep notes there free of
  private details. The frontmatter goes above the first line of any repo template:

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

  **A finished To-Do closes with the work.** When your work finishes a To-Do on the owner's dashboard,
  name its id (`GET /api/capture` lists the open ones): a line `Closes To-Do: <id>` in the PR body, and
  the id in `closes:`. The landing script closes each one when the PR merges; with no PR to land, close
  it yourself (`POST /api/capture/<id>/close` with an `X-Requested-With` header). A To-Do the work only mentions stays open.

  Then cover what changed, the evidence, what's left, and any decision the brief didn't cover. A
  `noticed:` item without one of the four dispositions, or an `outstanding:` item that names no
  blocker, is the mistake the drift scan flags on every note that has no `merged:` line (the field
  this schema replaced).
<!-- END agent-contracts:family -->

<!-- BEGIN agent-contracts:aemo-facts -->
<!-- source: facts/AEMO-FACTS.md sha256:b1d367751e0f — edit in cutout-z/agent-contracts, not here -->
## AEMO shared facts — every agent, every repo

One canonical home for cross-repo AEMO domain facts, so a fact established in one repo is never
invisible to an agent working in another (the battery-MLF lesson, 2026-10-05: the TLF orientation
was established inside one repo's rollout doc while other agents recomputed with the wrong factor).

**Who reads this:** any agent (Hermes, Claude Code, Codex) working in an AEMO repo. It is stamped
into each AEMO repo's `AGENTS.md` between `agent-contracts:aemo-facts` markers, and the logic-pass procedure
points here instead of duplicating facts. A fact here overrides anything remembered or re-derived.

**Read beside it (2026-10-21; paths in the `cutout-z/agent-contracts` checkout on `main`):** for a logic pass,
`agent-contracts/facts/aemo-logic-pass.md`; to pull NEMWEB, MMSDM or nemosis data, `agent-contracts/facts/nem-market-data.md`;
for an ETL publish or health failure, `agent-contracts/docs/data-pipeline-safety.md`.

**Maintenance:** append with date + source; supersede in place (`~~SUPERSEDED~~ <date> <reason>`).
Location: `agent-contracts/facts/AEMO-FACTS.md` (git, `cutout-z/agent-contracts`). Edit here only; `scripts/stamp.py` copies it into each AEMO repo's AGENTS.md.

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
