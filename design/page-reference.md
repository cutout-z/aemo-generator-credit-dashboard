# Page reference

The reference for work on the page (`docs/index.html`). The rules are in `AGENTS.md` § Presentation; where
the two differ, `AGENTS.md` wins. Checked against the code on 2026-12-17.

## The page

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
| Data | `docs/data/**`: generator JSONs (one per unit, plus station files), offer curves (`offer_curves/`), and market, quarterly, FCAS, outage and reference files. The app bar dates the data from `run_status.json` (`dataStatus()`): the data month, the NEM date of the last run, and **Stale** with its reasons under the bar when that run is over 36 hours old or the next month is overdue |

## Preview and screenshots

Serve `docs/` as the site root, as Pages does:
`python3 -m http.server 9350 --bind 127.0.0.1 -d docs`, then open `http://127.0.0.1:9350/#ADPBA1`
(serve the repo root for `design/tokens.html`). Screenshot with Playwright: cloud browsers cannot reach
`127.0.0.1`. **Screenshots never go in `docs/`**, the published site: evidence lives in `design/screens/`
(`verify-design.py --screens` writes `tokens-proof-*.png` and `after-<DUID>-*.png` there).
`verify-design.py` catches what a diff hides: a component class Tailwind purged, a chart created inside a
hidden panel (0px), a chart on hard-coded colours, theme-flip breakage.

## Pitfalls

- **Plotly renders 0px inside a hidden panel.** Always pass an explicit height (`ChartTokens.HEIGHTS`), and
  re-layout on reveal if a panel starts collapsed.
- **`initAxisRangeDrag()`** in `docs/index.html` is a hand-written capture-phase axis-drag handler (grab an
  axis to scale the range; it preserves box-zoom, wheel and double-click reset). It is load-bearing for how
  this page is used: if you restructure the charts, keep it working.
- **Three tests find the page's panels by id**: `tests/test_offer_curve_panel.py` asserts `#offerCurveWrap`
  and `#offersBox` each sit directly in `#panelOffers` and neither inside `#panelFCAS`;
  `tests/test_curtailment_copy.py` reads from `#panelEconCurtailment` to `#chartEconCurtailment`, and
  `tests/test_spread_day_basis.py` from `#panelMarketSpread` to `#spreadDuration`. Renaming those ids breaks
  the build, on purpose. No test reads the region filter or checks the page for an AER panel:
  `tests/test_aer_qa.py` checks only that the AER QA lane writes nothing but `aer_qa.json`.
- **Unit and offer-curve files are fetched by index.json's `file` key**, URI-encoded (`offerCurveUrl`),
  never by the raw DUID, which can contain `/` and `#`.
- **Tailwind purges unused classes.** After adding classes, run `./scripts/build-css.sh` and commit
  `docs/assets/app.css`, or the styling silently does nothing. The same script republishes
  `chart-tokens.js` and `portfolio.js`; edit the source in `assets/js/`, never the copy in `docs/assets/js/`.

## Design-pass screenshots

`design/screens/before-*.png` (`before-empty`, `before-top`, `before-mid`, `before-low`, `before-foot`,
`before-phone`) are the 2026-09 pass's baseline, and `after-*.png` its result at the same scroll positions
(`BRIEF.md`). A later design pass may take the same positions.
