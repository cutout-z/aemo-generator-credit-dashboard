# aemo-generator-credit-dashboard — repo contract

A public, static dashboard of credit metrics for NEM generators (generation, revenue, capacity factor,
curtailment, MLF, price capture, FCAS, offers, constraints), and the Python pipeline that builds its data
from AEMO's public files. Two kinds of work happen here: **presentation** (`docs/index.html`, `assets/`,
`design/`) and the **pipeline** (`src/`, `deploy/`, `tests/`). `README.md` documents the data sources
and methods; `design/page-reference.md` is the page's reference; this file says how work here happens.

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

## Rules for every change

1. **Work on a branch, never on `main`.** `main` is the public GitHub Pages site and the data lane's push
   target. A design pass gets its own branch (`design/<month>`). Two agents never edit the same files on
   one branch; on different branches they may.
2. **A PR never commits regenerated `docs/data/**`.** Only the lanes write it (§ Publishing). `data/` is
   the local cache, gitignored; `docs/data/processed-cache/**` is tracked by design (a cold runner and the
   gate restore `data/` from it).
3. **The lane never writes `docs/index.html`**: `deploy/run-update.sh` stages `docs/data/` only, so a run
   cannot clobber page work, and data never goes into the page. (The owner's recorded 2026-09-19 decision,
   in `src/config.py` and `src/aer_qa.py`, is narrower: AER QA data gets no panel, chart or page change.)
4. **Never invent data.** Every figure on screen traces to a file in `docs/data/`: no mock arrays, no
   placeholder numbers, no "for now" series. An empty panel is a state (the `.state` class), not a gap to fill. If a data file
   you need doesn't exist, stop and say so; don't synthesise it.
5. **Verify a UI change in a real browser** with real data: element present, height > 0, content
   non-empty. An HTTP 200 on the HTML file proves nothing.
6. **`bash scripts/gate.sh` is the bar** (§ Gates). Several tests read `docs/index.html`, and three find
   its panels by id (§ Presentation). If a change breaks a test, the change or the test is wrong,
   deliberately: say which in the commit message.

## Gates

`bash scripts/gate.sh` is the merge gate; the landing script runs it on the PR merged onto `main`. It
restores `data/` from the processed cache, builds `.venv/gate` from `requirements.txt` (the lane's
versions), then runs three legs and prints `gate: OK` only when all pass: `pytest` on `tests/` in that
venv; `scripts/verify-design.py` (the proof page and `#ADPBA1` in a real browser); and
`scripts/verify-interactions.py` (search, filters, period, fullscreen, CSV/XLSX, axis drag, deep links,
duration switch, offer-day select, reorder, resize, phone scroll). The browser legs run under the base
`python3`, which needs Playwright and its Chromium; the page-script tests need `node` (they skip
without it, so a gate run without `node` proves less); the gate needs the network.

Your bar is no new failure against the gate run on `origin/main` yourself. A bare `pytest` in a clone
with no `data/` fails in `tests/test_outputs.py` and `tests/test_s311_mlf_provenance.py`, which read the
missing `data/`: that is the environment, so run the gate instead of reporting those.

## Facts

| Fact | Source | Checked |
|---|---|---|
| Pages serves `docs/` on `main`; `deploy-pages.yml` deploys on every push to `docs/**` | `.github/workflows/deploy-pages.yml` | 2026-12-17 |
| The page is static: Plotly 2.35.2 and SheetJS 0.20.3 from CDNs, Tailwind 3.4.17 compiled to `docs/assets/app.css` (committed) | `docs/index.html`, `scripts/build-css.sh` | 2026-12-17 |
| The sidebar comes from `cutout-z/aemo-dashboards` (`nav.js`); a change there reaches this page with no PR here | `docs/index.html` | 2026-12-17 |
| `docs/data/**` and `run_status.json` are a data contract: readers outside this repo parse them | `src/run_status.py` | 2026-12-17 |

## Presentation

`design/page-reference.md` has the page's layout, entry points, deep links, themes, export, preview
recipe and pitfalls in full; read it before page work. The rules:

- **Design language:** `assets/css/tailwind.src.css` holds the tokens and is the only file with literal
  colours (`tests/test_design_assets.py` fails on any in the page); `design/design-tokens.md` has the
  rules. Colour belongs to an entity, never a series index; status is never colour alone (dot **and**
  word); `--faint` is the floor for 12px text; every chart has an explicit height.
- **After any class change run `./scripts/build-css.sh`** and commit `docs/assets/app.css` and
  `docs/assets/js/*.js`; Tailwind purges unused classes. Edit JS in `assets/js/`, never the published copy.
- **Keep `initAxisRangeDrag()` and the CSV/XLSX export working**, and keep the panel ids three tests
  find (`#panelOffers`, `#offerCurveWrap`, `#offersBox`, `#panelEconCurtailment`,
  `#chartEconCurtailment`, `#panelMarketSpread`, `#spreadDuration`).
- **Screenshots never go in `docs/`**, the published site: evidence lives in `design/screens/`.

## Pipeline

`python -m src.main` builds `data/` and `docs/data/**` (with `run_status.json`, the run manifest);
`python -m src.main --help` lists its flags. Lanes on the owner's NAS runner run `deploy/run-update.sh`
with per-lane `PIPELINE_ARGS` (`deploy/README.md`); the daily lane uses `--months-back 2 --refresh-mlf
--skip-constraints`. A run pulls `main`, runs the pipeline, runs `pytest tests/`, and commits and pushes
`docs/data/` only when it changed, the tests passed and `python -m src.run_status check-publishable`
accepts this run's `run_status.json`. A run that fails at any stage, or is stopped by HUP, INT or TERM,
publishes nothing, records the stage and exit code in the lane clone's `.git/run-update/`, and puts
`docs/data` back to the last commit (`deploy/README.md` § Failed runs). A run whose sync changes
`run-update.sh` re-executes the new copy once.

**Check a pipeline change on real data in a throwaway worktree**, never your working copy, where the run
mixes regenerated `data/` and `docs/data/` into your diff:
commit, `git worktree add --detach <tmp> HEAD`, run `bash scripts/gate.sh` there first (it restores `data/`),
then `python -m src.main` with the lane's arguments, then `.venv/gate/bin/python -m pytest tests/` on its
output; then `git worktree remove --force <tmp>`. The run downloads many GB into `<tmp>/data/`.

**Pipeline pitfalls**

- **`BIDPEROFFER_D` `BANDAVAIL` tranches are incremental**: a bid stack needs a running sum.
- **DUIDs can contain `/` and `#`** (`W/HOE#1`): never a raw DUID as a filename; use `_safe_filename`
  (`src/generate_json.py`), published as index.json's `file`.
- **Same-region FCAS blocks are regional averages** (`"scope": "regional_average"`), not duplicates.
- **nemosis brings only its default columns** (`nemosis.defaults.table_columns[<table>]`): asking for
  another never brings it, and deleting the cached parquet does not help. BIDPEROFFER_D has no
  `VERSIONNO` and needs none. `tests/test_bidperoffer_columns.py` pins its columns.
- **A capacity factor above its bound is a registration question first, and the bound is an
  instrument.** If the registered capacity is wrong, correct it in `config.CAPACITY_OVERRIDES` with the
  evidence (`README.md` § Capacity Factor > 1.0 and Registration Overrides). If the registration is right
  and the reading real (that section lists hydro units that run above nameplate), stop and bring the
  evidence to the owner. Never raise a bound or exempt a unit yourself.

## Publishing

- **Two writers put `docs/data/**` on `main`**, both outside PRs: the NAS lanes' commits, and
  `.github/workflows/monthly-update.yml`. That workflow is manual (`workflow_dispatch`), runs the pipeline
  (`--months-back N`, or `--full-refresh` when asked), checks only `tests/test_outputs.py`, then commits
  `docs/data/` and pushes `main` itself. Its last runs (2026-05-10, 05-11) failed or were cancelled.
- **A full refresh rewrites settled history** (`README.md`: an exceptional, audited mode). No file here
  says who approves one, so running it, or `monthly-update.yml` in either mode, needs the owner's yes for
  that run. Bring him the audit: the same run in a throwaway worktree, its gate result, and which months
  and DUIDs change against `main`.
- Code, page and docs reach `main` through PRs, under the family block's publishing and data conditions.

## Public repo

Everything here is public: files, commit messages, PR text, handback branches, screenshots. Outside the
stamped blocks (which name the contracts repo by design), name no private repo, host, home path, account
or person; write "the owner" and "the NAS runner".

## Finishing a change (the handback)

- [ ] All work committed and pushed **on the branch**; working tree clean.
- [ ] `bash scripts/gate.sh` run, with counts, any failure named, and `origin/main`'s result beside it.
- [ ] `./scripts/build-css.sh` run after the last class change, its output committed.
- [ ] For a UI change: screenshots of every surface you changed, at desktop and phone width.
- [ ] `git diff --stat origin/main` shows no `docs/data/**`.
- [ ] A short report: what changed, what you did not get to, and anything no rule covered.

If you run out of time mid-change: commit what works, push the branch, and say plainly what is half-done.
A half-migrated panel that is labelled is worth more than a clean-looking one that is not.
