# AEMO Generator Credit Dashboard

A credit risk analysis tool for Australian NEM (National Electricity Market) generators. Aggregates 5 years of operational data from AEMO to compute monthly generation, revenue, capacity factor, curtailment, MLF trajectories, price capture, FCAS participation, regional price spreads, binding network constraints, and LGC eligibility for registered generators.

**Dashboard**: [cutout-z.github.io/aemo-generator-credit-dashboard](https://cutout-z.github.io/aemo-generator-credit-dashboard/)

---

## Data Sources

### 1. AEMO NEM Registration & Exemption List
- **What**: Generator metadata — DUID, station name, fuel type, capacity, technology, region, connection point
- **Source**: [AEMO Registration List (.xls)](https://www.aemo.com.au/-/media/Files/Electricity/NEM/Participant_Information/NEM-Registration-and-Exemption-List.xls)
- **Update**: Refreshed by the weekly reference-data lane, or on full refresh

### 2. MLF Tracker summary (final and draft MLFs, connection points)
- **What**: Final MLF per DUID per financial year (FY15-16 onward), the next FY's draft MLFs when published, and each DUID's connection point
- **Source**: [`cutout-z/aemo-mlf-tracker`](https://cutout-z.github.io/aemo-mlf-tracker/outputs/summary.csv) (`src/fetch_mlf.py`), which ingests AEMO's final and draft MLF workbooks
- **Update**: `--refresh-mlf` (daily, weekly and annual lanes); cached as `data/mlf_tracker_summary.csv` and published in the processed-cache snapshot

### 3. AEMO MMSDM DUDETAILSUMMARY (dated loss factors)
- **What**: Every DUID's loss-factor periods with start/end dates: transmission factor (export `SECONDARY_TLF` for bidirectional units) and distribution loss factor
- **Source**: newest MMSDM monthly DUDETAILSUMMARY archive (~380 KB, `src/loss_factors.py`)
- **Use**: revenue applies the factor in effect on each interval's day, so a mid-year revision counts from its effective date; `revenue_loss_adjusted_aud` also applies the DLF

### 4. NEMOSIS Dynamic Data
- **What**: 5-minute interval operational data via [NEMOSIS](https://github.com/UNSW-CEEM/NEMOSIS) (AEMO's public data API wrapper)
- **Tables**:
  - `DISPATCH_UNIT_SCADA` — actual generation output (MW) per DUID
  - `DISPATCHPRICE` — regional spot price (RRP) and FCAS prices (8 markets), AUD/MWh
  - `TRADINGPRICE` — 30-minute regional price, used for revenue in months before five-minute settlement (1 Oct 2021)
  - `DISPATCHLOAD` — bid-in `AVAILABILITY` for the curtailment proxy (`UIGF` is fetched but not used by any published metric)
  - `BIDPEROFFER_D` — daily bid/offer data per DUID, used for per-DUID FCAS participation factors (services offered, share of intervals offering, average/peak offered MW by service) and for per-interval energy offer volumes (BANDAVAIL1-10 on BIDTYPE='ENERGY' rows)
  - `BIDDAYOFFER_D` — daily 10-band energy offer prices per DUID (with rebid versions via VERSIONNO), combined with the volumes above for offer-curve factors
  - Batteries (bidirectional units, since IESS in June 2024) offer ENERGY and regulation FCAS separately for discharging (`DIRECTION = GEN`) and charging (`LOAD`); contingency FCAS is one combined `BIDIRECTIONAL` offer. The existing offer and FCAS fields are the discharging side; the charging side is published beside them as separate fields (see `docs/FUTURE_DATA_SOURCES.md`, *Battery charging side*)
- **Also**: `DISPATCHCONSTRAINT`, `GENCONDATA` and `SPDCONNECTIONPOINTCONSTRAINT` for the binding-constraint panel (monthly constraints lane, see `deploy/README.md`)
- **Coverage**: Rolling 5 years of history
- **Update**: Daily incremental on the NAS (last 2 months reprocessed to capture late-arriving data)

### Data Capture

The target production model is frequency-driven scheduled automation on the NAS. Daily market-data runs reprocess the recent overlap window, weekly reference-data runs refresh generator metadata, and an annual MLF lane forces lightweight loss-factor publication checks. The validated processed history is published as a compact `docs/data/processed-cache` snapshot so cold runners can restore settled monthly facts without rebuilding the full raw AEMO history. NEMOSIS still handles its own large raw-data cache on persistent NAS storage for backfills and recent source refreshes.

**Incremental mode** (default): restores the settled processed-cache snapshot, reprocesses only the recent mutable overlap window, verifies that older settled months are unchanged, then republishes the compact snapshot.

**Full refresh** (`--full-refresh`): exceptional audit/remediation mode only. Routine automation should not use it; historical data is treated as settled unless a deliberate audited methodology change requires rewriting it.

### Future data sources

`docs/FUTURE_DATA_SOURCES.md` tracks not-yet-built sources: BIDDAYOFFER energy offer curves, ASX electricity futures, ST/MT PASA forecasts, FPP-era data, and the participant-only prudential data gap. AEMO Generation Information (quarterly), network outages and the AER market-statistics QA cross-check have shipped — see that document's **Built** sections.

---

## Calculation Methodology

All metrics are computed at monthly granularity from 5-minute interval data.

| Metric | Formula | Notes |
|--------|---------|-------|
| **Generation (MWh)** | `sum(SCADAVALUE) / 12` | 5-min MW readings converted to MWh. Negatives clipped to zero. |
| **Implied 100% Merchant Revenue (AUD)** | `sum(SCADAVALUE / 12 × RRP × MLF)` | Revenue assuming 100% merchant (no PPA hedge), MLF in effect on each interval's day (`revenue_aud`). `revenue_loss_adjusted_aud` also applies the DLF and is what the page shows where present. RRP is the settlement price: the 5-minute dispatch price from Oct 2021, the 30-minute trading price before. Excludes FCAS and LGC income. |
| **Capacity Factor (%)** | `Generation_MWh / (Registered_MW × Hours_in_Month)` | Ratio of actual to theoretical maximum output. A station divides by the registered MW of the members that reported that month (`capacity_basis_mw`), so a never-reporting unit does not dilute it; a portfolio does the same and leaves out batteries, whose files report discharge only. Registered_MW is the Registration List's Reg Cap, except for the units in `CAPACITY_OVERRIDES` (below), whose files carry `capacity_override` with the List's own figure: the page calls their capacity corrected and compares Gen Info with the List's figure; for many batteries and solar farms it is the connection or inverter rating and sits above the same list's Max Cap and the Generation Information register's capacity (LIMBESS1 141 MW against 50 MW), so the page shows the Gen Info figure beside it and flags a gap of 20% or more. |
| **Curtailment proxy (%)** | `1 - (Σ SCADA / Σ AVAILABILITY)` | Solar and wind only. A forecast-to-output shortfall against DISPATCHLOAD `AVAILABILITY` (bid-in availability, which includes outages), not measured curtailment. No grid/mechanical split is published. |
| **Estimated Economic Curtailment (%)** | `Σ (AVAILABILITY − SCADA) during RRP < $0 / Σ AVAILABILITY` | Solar and wind only. Proxy for voluntary bid-off during negative price periods. It is the negative-price part of the curtailment proxy and is capped at it. |
| **Captured Price (AUD/MWh)** | `sum(SCADAVALUE × RRP) / sum(SCADAVALUE)` | Volume-weighted average price received when actually generating. |
| **Avg Regional RRP (AUD/MWh)** | `mean(RRP)` over the intervals the unit reported SCADA | The regional time-weighted average for a unit that reports every interval; a unit with gaps is compared with its own intervals only (Aug 2026: 116 of 122 NSW units at $75.71, ERB02 $72.14). A station or portfolio weights each member's average by that member's generation, the weights its captured price uses (`avg_rrp_weighting: generation`); a month with no generation has none. A unit whose months merge a predecessor DUID's (HPR1, WKIEWA1) weights each DUID's average by its generation in those months (`lineage_avg_rrp_weighting: generation`), and the page's label says so. |
| **Price Capture Ratio** | `Captured_Price / Avg_RRP` | >1.0 = captures premium prices. <1.0 = captures below-average prices (common for solar). |
| **Peer percentile** | share of peers below the unit, ties counted half | Peers are units of the same kind of plant in the same region, or NEM-wide when the region has fewer than 5 others, over the 12 months most unit files end at. The kind is AEMO Generation Information's technology, split by its detail: coal, open-cycle gas, combined-cycle gas, gas steam turbine, dam, pumped and run-of-river hydro, solar, wind, battery (solar, wind and battery units without Gen Info fall back to the fuel); it must agree with the Registration List fuel, and a unit of unknown or mixed type (Gen Info "Other", landfill gas listed as a gas turbine, gas or hydro before Gen Info's detail is published) is neither ranked nor a peer; the one mix counted is a combined cycle whose gas and steam turbines Gen Info lists as separate units of one DUID (CPSA), which is combined-cycle gas. A kind with fewer than 6 counted units NEM-wide ranks nobody: over the November 2025 – October 2026 window, gas steam turbine (5 units: NPS, TORRB2–4, TULLYSM1) and pumped hydro (3); `peers.json` lists such kinds under `groups_unranked` and the page gives them as the reason for no rank. Without Gen Info no `peers.json` is written (`rule_version` stamps the rules a file was built by). A unit counts only with all 12 months of generation, capacity factor and revenue published, output for at least 12 months before the window, and no Gen Info unit listed as anything but In Service or Announced Withdrawal. Revenue is per registered MW, capacity factor the mean of the monthly values, MLF the latest final (same year only); generation is not ranked (its rank tracked unit size). Registered capacity is the dashboard's, with its corrections (`CAPACITY_OVERRIDES`, marked `capacity_override`), so a corrected unit is ranked on its corrected MW. Where registered and Gen Info capacity differ by 20% or more the per-MW and CF ranks say so. Solar is not split fixed from tracking. |
| **Price Distribution** | Generation-weighted histogram across 22 bins | `< -100`, then $10 bins from −100 to 100, then `> 100` AUD/MWh (`config.PRICE_BINS`); per-bin MWh are published alongside the shares. |
| **LGC Eligibility** | `fuel_type in {Solar, Wind, Hydro, Other Renewable}` | For eligible generators, 1 MWh ≈ 1 LGC created. Volume only, no revenue estimation. |

### Key concepts

- **MLF (Marginal Loss Factor)**: Adjusts generator revenue for transmission losses. FY26-27 finals run 0.82–1.14 (5th–95th percentile 0.88–1.01). A lower MLF means more energy lost in transmission, reducing effective revenue.
- **Draft MLF**: AEMO publishes indicative MLFs for the upcoming FY around March each year. Shown as a distinct marker on the MLF trajectory chart.
- **Intervention filtering**: AEMO manual market interventions (`INTERVENTION != 0`) are excluded from price and dispatch data (~0.5% of records).
- **Financial year convention**: July 1 to June 30. MLFs are published per FY.
- **FCAS prices**: 8 regional FCAS markets (Raise/Lower × 6s/60s/5min/Regulation) shown as context and labelled **regional average** — they describe the market, not the generator. Per-generator FCAS participation factors are estimated from bid offers (BIDPEROFFER_D); actual enablement and revenue are participant-only data and not estimated. Energy offer-curve factors (the per-generator `offers` block) are built the same way from BIDDAYOFFER_D prices plus BIDPEROFFER_D ENERGY volumes — offer-based estimates of bid behaviour (band positioning, negative-band willingness), not dispatch outcomes.

### Curtailment methodology note

Curtailment is a forecast-to-output shortfall proxy: `1 - (Σ SCADA / Σ AVAILABILITY)` over the month, from DISPATCHLOAD's bid-in `AVAILABILITY` (outages included), for solar and wind only (metric version `2.0-proxy`). It cannot separate network constraints from outages: the former grid/mechanical split from `INTERMITTENT_GEN_SCADA` quality flags was retired because the flags record telemetry agreement, not why output was limited. Station and FY rollups divide summed actual energy by summed availability energy, never an average of monthly percentages.

Economic curtailment is the negative-price part of the same shortfall, `Σ (AVAILABILITY − SCADA) during RRP < $0 / Σ AVAILABILITY`, capped at the total proxy.

### Regional Price Spreads (BESS arbitrage) methodology

The **Regional Price Spreads** panel is a market-level view — the same series applies to every unit in the region — estimating the spread a battery could capture by charging in the cheapest intervals of the day and discharging in the most expensive. Each day has 288 five-minute intervals (24 h × 12). For each day and region, `DISPATCHPRICE` intervals are ranked by price and two capture windows are defined — the top (highest-priced) and bottom (lowest-priced) **duration × 12** five-minute intervals:

| Duration | Window size (5-min intervals) | Fraction of day |
|----------|-------------------------------|-----------------|
| 1h | 12 | 1/24 |
| 2h | 24 | 1/12 |
| 4h | 48 | 1/6 |
| 8h | 96 | 1/3 |
| Decile | fixed top/bottom 10% of intervals | ≈ 2.4h equivalent |

The daily spread is the top-window average minus the bottom-window average: simple means of the 5-minute prices (each interval weighted equally; there is no volume, so the published `vwap_*` field names are historical). Days are interval-ending (00:05–24:00). Because wider windows necessarily blend progressively more mid-priced intervals, the realisable spread **declines monotonically with duration** — 1h ≥ 2h ≥ 4h ≥ 8h for the same day and region. This is a structural property of the method, not a market signal.

The **Decile** option (fixed top/bottom 10% of intervals, ≈ 2.4h) is the legacy 1–2h battery proxy, retained for continuity with the AEMO QED benchmark. The quarterly rollup in `docs/data/market_daily.json` stores per-duration quarterly average spreads plus divergence ratios against the QED NEM battery charge/discharge spread:

| Quarter | QED benchmark spread (AUD/MWh) |
|---------|-------------------------------|
| 2025Q2 | 342 |
| 2026Q1 | 121 |
| 2026Q2 | 51 |

Data: `docs/data/market_daily.json` → `regions.<code>.by_duration.{1h,2h,4h,8h}` with `vwap_high[]`, `vwap_low[]` and `spread[]` daily arrays, plus the legacy decile fields.

### FCAS participation factors (BIDPEROFFER_D)

Per-DUID FCAS participation is derived from AEMO **BIDPEROFFER_D** daily offer data:
- **Services offered** — which of the 8 FCAS markets (Raise/Lower × 6s/60s/5min/Reg) the DUID offers into
- **Share of intervals offering** — how consistently each service is offered
- **Average / peak offered MW** per service

These appear as a summary box on the generator card. The regional FCAS price chart is explicitly labelled **scope: regional average** — it describes the market the generator operates in, not the generator's own FCAS behaviour or revenue. Actual enablement and FCAS revenue remain participant-only data.

**Era note**: from **8 June 2025** the NEM is in the FPP (Frequency Performance Payments) era — AEMO's causer-pays global FCAS factors ceased — so participation semantics before and after mid-2025 are not directly comparable.

### Network outages (MMSDM NETWORK_OUTAGEDETAIL)

The network-outage lane slices AEMO's monthly transmission outage register into `docs/data/network_outages.json`: **scheduled outage-days per region by voltage class** for the processed months, plus the active/upcoming windows and AEMO's standing (2098–2202) windows.

- **Outage-days** = the days of a window's *submitted* start/end that fall inside the processed month (an open or far-future end runs to month end). Windows withdrawn by the participant (`WDRAWN`, `WD REQ`) are kept in the local snapshot but excluded from the metric.
- **Region and voltage are not in the outage table.** Region is joined from `NETWORK_RATING` (exact equipment key, then substation majority) and `NETWORK_SUBSTATIONDETAIL` (substation-level region); voltage from `NETWORK_EQUIPMENTDETAIL` (latest `VALIDFROM`), bucketed into 500/330/275/220/110–132/33–66/<33 kV. Rows that join nowhere are dropped from the rollup and counted in `summary.unjoined_region_windows` — never assigned a guessed region.
- **Read it as planned exposure**: a long-dated maintenance window counts for every month it spans, which is the point — it is the leading indicator for MLF drift and curtailment on the units behind that element, and it complements the binding-constraints panel. This lane publishes data only (no dashboard panel) because network outages are element-level network context, not a per-generator attribute.

### AER market-statistics QA cross-check (quarterly CSV suite)

The AER re-publishes a small quarterly CSV suite ~6–8 weeks after quarter end (VWA spot prices per region, counts of 30-minute prices below $0 and above $5,000, total FCAS costs). `src/aer_qa.py` ingests it and cross-checks the regulator's published picture against our own derived aggregates — `docs/data/market_daily.json`'s `quarterly` block (the **live** rollup, rewritten every daily run from the accumulated factor history) with `docs/data/market_quarterly.json` kept only as a **legacy fallback** for region×quarter keys the live artifact lacks (its writer was retired when the rollup moved into market_daily.json, so the copy on disk is a frozen snapshot — see the 2025Q4 note below) — using the same warn-band philosophy as the QED benchmark: a divergence is an **investigate flag, never a run failure**.

**This is a QA process, not a dashboard feature** — per the owner's decision, nothing in `docs/index.html` reads `docs/data/aer_qa.json`. There is no chart, no panel and no UI change: the value is catching a derivation drift against an independent publisher.

| AER series | Compared against | Band |
|---|---|---|
| Quarterly regional VWA spot price | our quarterly time-weighted average price `avg_price` (mean of the daily 5-minute means) | AER VWA ÷ `avg_price` must be 0.95–1.8 (the 2026-08 edition's 40 region-quarters ran 1.005–1.635); a quarter whose factor history predates `avg_price` is `skip`, never a pass |
| Count of 30-min prices below $0 | our `neg_price_share` (share of 5-min intervals) | ratio 0.5–2.0; a quarter with <50 intervals on both sides is `below_noise_floor`, not a warn; a quarter our aggregate only partly spans is `partial_coverage`, not a warn |
| Count of 30-min prices above $5,000 | no counterpart column in our artifact | ingested and published as **reference only** (`not_comparable` + reason) |
| NEM total FCAS cost ($m) | no counterpart (we track FCAS *price* factors, not cost totals) | reference only |

- **Denominators differ by construction** for the negative-price check: the AER counts 30-minute *trading* intervals (48/day → 4,368 a quarter), ours is the share of 5-minute *dispatch* intervals. The band is wide on purpose — a hit means gross divergence, not an equality assertion.
- **The window has to match the quarter too.** A whole-quarter regulator figure cannot be ratio-banded against a window that starts (or ends) mid-quarter: `days_covered` is checked against the quarter's calendar days and anything under `AER_QA_MIN_COVERAGE_RATIO` (90 %) is recorded as `partial_coverage` with the shortfall spelled out — counted, published, never a warn. Each check also records `our_source` (`market_daily` / `market_quarterly`), so a legacy-snapshot fallback is visible in the artifact instead of silently skewing a verdict.
- **Publication lag is not a data problem.** `AER_QA_PUBLISH_LAG_WEEKS = 8` gives the quarter the AER should have published by now; a quarter the edition does not yet cover reports `awaiting_edition` (never a warn), so "not published yet" can never be misread as a data-quality alarm.
- **Access is two-step and recorded.** The chart pages link the CSVs, but they sit behind a bot-management interstitial (live-probed 2026-09-19: HTTP 200 with a ~2.4 KB `bm-verify` stub from this network, for every slug), while the static `/sites/default/files/<edition>/…CSV` assets serve clean quarterly CSVs (1.4–2.9 KB, HTTP 200). The lane therefore scrapes the page href when it can and falls back to the last-verified seed URL in `config.AER_QA_SEED_URLS`, publishing which route (**`page_scrape` / `seed_url`**) produced each series. Refresh the seed folder date (e.g. `2026-11`) when a new edition lands; a stale seed is detected by edition stamping, never compared blindly.
- **Edition stamping**: `edition.content_sha256` per series + the latest quarter the edition covers. An unchanged edition is not re-fetched and a re-run leaves the artifact byte-identical (S3-12 semantic-diff publish gate).
- **Outputs**: `docs/data/aer_qa.json` (pass/warn counts, per-check detail, bounded recent reference values, warn `findings`) and the `aer_qa` lane record in `docs/data/run_status.json`. Parsed reference values are cached machine-locally under `data/aer_qa/` (never committed). A failed fetch retains the last-known-good edition and reports the lane **degraded**; `--skip-aer-qa` skips the lane entirely.
- **First live run** (AER 2026-08 edition, 2026-09-19): 27 pass / 1 warn / 2 reference-only across 4 series. The single warn — TAS1 2025Q4 negative-price share, ours 3.00 % vs the AER's 8.04 % (ratio 0.37) — was diagnosed the same day as a **comparison-window artifact, not a share-calculation bug**. The lane's then-only source, `market_quarterly.json`, is a frozen snapshot (its writer was dropped when the rollup moved into `market_daily.json`); the copy on disk spans 2025-11-01 → 2026-08-01, so its "2025Q4" row covers 61 of 92 days and misses October — Tasmania's heaviest negative-price month of that quarter (12.8 % of 5-minute intervals, vs 2.9 % in November and 3.3 % in December). Over the full 92 days our own `neg_price_share` is 6.39 % (1,693 of 26,496 raw `DISPATCHPRICE` intervals; on the AER's own 30-minute trading basis our raw prices give 357 of 4,417 ≈ 8.08 %, within two intervals of the published 355) → ratio 0.75, inside the band. The stale window also moved the other regions by 1–2 points (SA1 0.48 vs 0.46, VIC1 0.42 vs 0.41, QLD1 0.27 vs 0.28) — inside the band, so only TAS1 tripped. Fixed by reading the live rollup first plus the `partial_coverage` guard; the re-run against the same edition is **67 pass / 0 warn** (10 `partial_coverage`, all 2024Q3 — our series starts 2024-08-01, so that quarter can never be like-for-like).

### Binding network constraints

The Binding Network Constraints panel maps the generator's connection point to constraints via `SPDCONNECTIONPOINTCONSTRAINT` and counts binding hours (marginal value > 0) from `DISPATCHCONSTRAINT`.

- **Classifies each constraint** from the AEMO ID taxonomy: **Own unit** (the DUID's own constraint), **Commissioning** (hold-point caps), **Non-conformance**, and **System** — where `N>` / `N>>` are system-normal trip constraints
- **Dated unit cap**: on a single-unit page, a line above the table names the caps on the unit's own output it can identify among the constraints listed: a hold point or zero limit whose constraint ID names the DUID and carries the MW figure, with a description that agrees and carries the unit's number when another unit shares its station or DUID stem. A cap shows only at or below 90% of the smaller of registered and Gen Info capacity (the figure the line quotes, with its source), and only when cap MW x hours bound fits the unit's generation in every month listed (within 5% + 1 MWh); otherwise the page drops it, so new data can hide a line but cannot fail the daily run. The line gives the months a cap bound and the hours in them (for a solar unit's 0 MW cap, hours that can include night); other limits may apply. Station pages, and shared, lower, conditional, charge-side or energy-limit (`#<DUID>_E`) rows, get no line

---

## Dashboard

A single-page static site built with vanilla HTML/CSS/JS and [Plotly.js](https://plotly.com/javascript/) for charting. No build step or framework.

### Features
- **Search**: Real-time autocomplete by station name or DUID, with region and fuel type filters
- **Station aggregation**: Multi-DUID stations (e.g. Clarke Creek Wind Farm) appear as a single aggregated entry with summed generation/revenue, station-level curtailment/constraint charts, and per-DUID MLF traces. A station's fuel is its dominant fuel by registered MW (hybrids also publish `fuel_mix`)
- **Unit lineage**: a renamed, converted or merged unit keeps its history under its successor (`config.DUID_SUCCESSORS`: HPRG1 → HPR1, WKIEWA2 → WKIEWA1); the JSON says which DUID each month came from
- **Generator card**: DUID, station, region, fuel type, technology, capacity, connection point
- **Time selector**: 3M / 6M / 12M / 3Y / 5Y for the monthly performance group (KPIs, MLF and the fixed-window panels are not affected)
- **Duration selector**: The Regional Price Spreads panel parameterizes the capture window (1h / 2h / 4h / 8h / Decile)
- **Energy offers and FCAS participation**: per-DUID offer behaviour (BIDDAYOFFER_D + BIDPEROFFER_D) and FCAS offers (BIDPEROFFER_D), offer-based estimates, never settled revenue
- **Constraints classification**: Binding constraints classified as Own unit / Commissioning / Non-conformance / System
- **Scope labelling**: Market-level panels are explicitly labelled (regional average / applies to every unit in the region) so they are not mistaken for generator-level data
- **Methodology tooltips**: Hover over any chart title for formula, methodology, and caveats
- **Export**: CSV and XLSX of every block on the page
- **URL hashing**: Bookmark any generator directly (e.g. `#CLRKCWF1`)

### Panels (as on the page)
1. **KPI row** — generation, spot energy revenue (MLF × DLF where published), capacity factor, latest MLF; under each, the change on the same months a year earlier (units, and stations whose members all reported in both years; none while either year falls in the first 12 months of output or Gen Info lists a unit as commissioning, for a station of any member by the station file's `members` record of each member's first output month and Gen Info statuses, none when that record is missing or a member's status unknown, and no % on a base under 1% capacity factor) and the unit's percentile among peers (`peers.json`) for revenue per MW, capacity factor and MLF
2. **Generation** — monthly MWh, annotated with LGC equivalence for eligible renewables
3. **Capacity Factor** — monthly, with the peers' median line (units only, when `peers.json` is published) and a 12-month average
4. **Curtailment Proxy** — solar/wind only
5. **Estimated Economic Curtailment** — solar/wind only
6. **Price Capture** — captured price vs the regional average over the unit's reporting intervals
7. **Generation (Last 12 Months)** — daily MWh and daily CF; partial days in the warn colour
8. **MLF Trajectory (Annual)** — final MLFs with the draft FY marker; per-DUID traces for stations
9. **Spot Price Exposure** — generation share across price bins
10. **Energy offers — this unit** — offer factors and the day/month bid stack
11. **Regional FCAS Prices** — regional averages, labelled as such
12. **Regional Price Spreads (BESS Arbitrage)** — market-level, duration-parameterized
13. **Binding Network Constraints** — hours bound per constraint, classified, with the data window labelled. The table and heatmap cover the same 15 IDs (most hours bound). A description AEMO reworded is one row with the latest wording; a different limit under the same ID (`#GPWFWST2_E1` at <= 5 MW, then <= 126 MW) is its own row, so an ID's rows add up to its heatmap line

## Running Locally

### Prerequisites
- Python 3.11+
- Dependencies: `pip install -r requirements.txt`

### Commands

```bash
# NAS daily lane (production schedule)
python -m src.main --months-back 2 --refresh-mlf --skip-constraints
pytest          # full suite (tests/test_outputs.py needs the lane's data/ dir)

# Incremental update (last 2 months)
python -m src.main

# Exceptional audited rebuild only (not for routine automation)
python -m src.main --full-refresh

# Custom lookback
python -m src.main --months-back 6

# Metadata only (regenerate JSON from cached aggregates)
python -m src.main --metadata-only

# Refresh generator metadata without a full historical rebuild
python -m src.main --months-back 2 --refresh-metadata

# Refresh MLF tracker data without a full historical rebuild
python -m src.main --skip-scada --skip-constraints --refresh-mlf

# Skip SCADA download (use cached data)
python -m src.main --skip-scada
```

### View dashboard locally
```bash
open docs/index.html
```

---

## Deployment

Hosted on **GitHub Pages** from the `docs/` directory. The NAS runs the daily data lane and pushes changed `docs/data` files to `main`; the lightweight `deploy-pages.yml` workflow then publishes the site.

### Automated schedule
- **Daily market data**: NAS daily lane runs `python -m src.main --months-back 2 --refresh-mlf --skip-constraints`, then the full test suite (`pytest tests/`), then commits and pushes `docs/data`
- **Weekly reference data**: NAS scheduled lane refreshes generator registration metadata plus MLF tracker data without forcing a full historical rebuild
- **Annual MLF lane**: NAS scheduled lane forces a lightweight MLF refresh around final MLF publication season without touching SCADA or constraints
- **Monthly constraints lane**: `deploy/env.constraints.example` refreshes binding-constraint hours; `run_status.json` reports the `constraints` source degraded once its data trails generation by more than two months
- **Manual trigger**: GitHub Actions remains available via `workflow_dispatch` for verification/fallback, but the NAS is the primary scheduled data runner for normal bounded-cache automation

See `deploy/README.md` for runner setup details.

---

## Data Quality & Pipeline Safeguards

The daily lane enforces systematic quality gates — a failure stops the run and alerts rather than publishing suspect data:

- **Freshness guards**: the pipeline hard-fails if the latest monthly aggregate is older than 75 days or the latest daily data older than 75 days (AEMO's monthly archive lands 12–28 days after month end, so the newest month can be ~59 days old just before the next one; both limits leave about two weeks for a late archive); the manifest records the actual ages, and a Mac-side alert (via autopull) flags staleness
- **Optional-source retention (S3-08)**: FCAS/offer factor lanes are optional — when one fails or delivers nothing new, the pipeline retains the last-known-good factor history from its cache (blocks keep their as-of month and are stamped `source_status: "retained_stale"` in the published generator JSONs) instead of erasing populated panels from an otherwise-successful run
- **Factor-block continuity guard**: publication is rejected outright when a populated `fcas_participation`/`offers`/`offer_curve` block would vanish without a documented reason (a cleanly-run source may attest a unit genuinely has no offers; a degraded/errored/skipped lane may not)
- **Run-status manifest**: every publish writes `docs/data/run_status.json` — a machine-readable record of each source lane's status/coverage/as-of/error (including the market-spread and constraint lanes) plus the freshness-guard results, data ages and what the run wrote (`outputs.peers_file` is true only when that run wrote, or kept unchanged, `peers.json` with its ranks, so an unpublished or left-over file costs no request; `outputs.peers_rule_version` is the peer rules the run applied, and once a run of the current rules has happened `tests/test_outputs.py` requires the published `peers.json` to be theirs and equal to a rebuild, while a file of earlier rules is skipped until the lane rebuilds it). The Mac-side autopull staleness check reads it, so a degraded optional source alerts through the existing operator-status channel instead of hiding behind fresh core data
- **Fuel-aware daily capacity-factor bounds**: daily CF is checked against hard bounds — hydro 1.25, non-hydro 1.10 — a breach fails the run
- **Monthly CF > 1.0 audit**: `src/audit_cf.py` lists units needing investigation; the current list covers TAS/NSW hydro peakers KAREEYA1–4, POAT110 and FISHER, plus gas units BW02, OSB-AG and QPS3 under review
- **BARRON correction**: BARRON-1/2 capacity corrected 21 → 33.2 MW with a retroactive history fix (see below)
- **Test suite**: the full `tests/` suite runs in the daily NAS lane after the data update; failures block the commit + push
- **Resolved audits**: the Apr-2026 WANDSF1/EMERASF1 finding was resolved as regional-average labelling semantics (the data describes the market, not the unit)

---

## Project Structure

```
├── src/
│   ├── main.py                 # Pipeline orchestrator, lanes, run manifest
│   ├── config.py               # Constants, URLs, fuel mappings, overrides, unit lineage
│   ├── download_metadata.py    # AEMO Registration List parser
│   ├── fetch_mlf.py            # MLF Tracker summary: final/draft MLFs, connection points
│   ├── loss_factors.py         # DUDETAILSUMMARY dated transmission/distribution loss factors
│   ├── download_scada.py       # NEMOSIS SCADA + dispatch load
│   ├── download_dispatch.py    # NEMOSIS dispatch prices (+ FCAS) and pre-5MS trading prices
│   ├── download_constraints.py # Binding constraints, constraint definitions, versioned CP mapping
│   ├── download_bids.py        # BIDPEROFFER_D (FCAS + energy volumes)
│   ├── aggregate.py            # Monthly/daily metrics, constraint hours
│   ├── lineage.py              # Renamed/merged units folded into their successor
│   ├── offer_curves.py         # Energy offer factors and bid stacks
│   ├── fcas_factor.py          # FCAS participation factors
│   ├── market_factors.py       # Regional daily price spreads + quarterly rollup
│   ├── generate_json.py        # Unit/station JSON, index, curtailment_by_fy.csv
│   ├── peers.py                # peers.json: unit percentiles among same-technology peers
│   ├── generate_market_json.py # market_daily.json
│   ├── geninfo.py              # AEMO Generation Information lane
│   ├── network_outages.py      # MMSDM network outage lane
│   ├── aer_qa.py               # AER quarterly QA cross-check
│   ├── run_status.py           # Lane records, continuity guard, run manifest
│   ├── freshness.py            # Freshness guards
│   ├── processed_cache.py      # Processed-cache snapshot publish/restore
│   └── audit_cf.py             # Capacity factor audit — flags stale registrations
├── tests/                      # Test suite — runs in the daily lane
├── docs/
│   ├── index.html              # Dashboard SPA
│   ├── FUTURE_DATA_SOURCES.md  # Not-yet-built data source backlog
│   └── data/
│       ├── index.json          # Generator + station search index
│       ├── market_daily.json   # Market-level daily price-spread series (by duration) + quarterly rollup
│       ├── run_status.json     # Run manifest (lane status, as-of, data ages)
│       ├── peers.json          # Unit percentiles among same-technology peers, 12-month window (src/peers.py)
│       ├── generators/         # Per-generator and per-station JSON files (only those in index.json)
│       └── processed-cache/    # Compact settled-history cache snapshot
├── data/                       # Local cache (gitignored)
│   ├── *.feather               # Working processed data cache
│   └── nemosis_cache/          # Raw AEMO data cache
├── deploy/                     # NAS runner scripts and lane env examples
├── .github/workflows/
│   ├── deploy-pages.yml        # GitHub Pages deployment
│   └── monthly-update.yml      # Manual/fallback CI data runner
└── requirements.txt
```

---

## Why no WEM (Western Australia)?

This dashboard covers only the NEM (National Electricity Market — NSW, QLD, VIC, SA, TAS). The WA Wholesale Electricity Market (WEM) is excluded because AEMO stopped publishing public facility-level generation data after the WEM Reform went live on 1 October 2023.

**What happened**: Before the reform, AEMO published monthly facility SCADA CSVs at `data.wa.aemo.com.au/datafiles/facility-scada/`. The last file covers 1 October 2023 only (513 KB vs the typical ~7 MB for a full month). No replacement public dataset was created. The `operational-measurements`, `balancing-summary`, and `load-summary` directories all stopped at the same date.

**What still exists**: AEMO continues to publish system-level aggregate generation (`tt30gen`) and some STEM/bidding data, but nothing with per-facility generation. The WEM Data Dashboard on aemo.com.au is a view-only Power BI embed with no downloadable data. The AEMO API portal (`dev.aemo.com.au`) has WEM APIs for bids, dispatch instructions, and settlement — but these are participant-only (require AEMO registration and accreditation) and don't include metered SCADA.

**Open Electricity** (`api.openelectricity.org.au`) may carry post-reform WEM facility data, but requires an API key and its upstream source for post-reform data is unverified.

This dashboard previously included pre-reform WEM data (Jul 2012 – Sep 2023) but it was removed because frozen historical data without ongoing updates provides limited credit risk value.

---

## Capacity Factor > 1.0 and Registration Overrides

Some generators report monthly capacity factors exceeding 1.0, meaning their actual SCADA output exceeds the nameplate capacity recorded in AEMO's NEM Registration List. These fall into two categories:

### Stale registrations (corrected via overrides)

Generators that have been physically uprated but whose registration data was never updated. These are corrected in `config.py` via `CAPACITY_OVERRIDES`:

| DUID | Registered MW | Override MW | Reason |
|------|--------------|-------------|--------|
| HUMENSW | 29 | 58 | Both Hume NSW units dispatch under one DUID; registered at single-unit capacity |
| HUMEV | 29 | 58 | Hume's output switches between its NSW and VIC DUIDs; AEMO dispatched HUMEV at 40 MW in Nov 2026 |
| LOYYB1 | 500 | 580 | Loy Yang B Unit 1 uprated; AEMO constraint `#LOYYB1_E1` caps at 580 MW |
| LOYYB2 | 500 | 580 | Loy Yang B Unit 2 uprated; peak SCADA consistently ~585 MW |
| BARRON-1/2 | 21 | 33.2 | Capacity corrected; retroactive history fix applied (peak SCADA consistently above registered capacity) |

HUMENSW and HUMEV each carry Hume's 58 MW station total, because either DUID can carry the whole station's output. Each one's own page and capacity factor are right, but they are one station counted twice: a portfolio holding both counts 116 MW, so its capacity reads high and its capacity factor low, and the page's portfolio view says so.

The pipeline runs an automated audit (`src/audit_cf.py`) after each aggregation that flags DUIDs with CF > 1.0 in three or more months, reporting whether they are already overridden or need investigation.

### Hydro headwater effect (not corrected — real physics)

Hydro generators can physically exceed their nameplate capacity when reservoir head (water level) is high. Higher head increases the pressure drop across the turbine, producing more power from the same flow rate. This is normal operating behaviour, not a data error.

The following hydro DUIDs regularly show CF > 1.0 and are **intentionally not overridden**:

| DUID | Registered MW | Typical Overrun | Months > 1.0 | Location |
|------|--------------|-----------------|---------------|----------|
| KAREEYA1–4 | 21 each | ~2–5% | 7–10/61 | Tully Falls, QLD |
| POAT110 | 100 | ~5–10% | 4/61 | Poatina, TAS |
| FISHER | 43 | ~5% | 3/61 | Fisher, TAS |
| LEM_WIL | 82 | ~5% | 2/61 | Lemonthyme/Wilmot, TAS |
| REPULSE | 28 | ~15% | 2/61 | Repulse, TAS |

The current CF > 1.0 audit list covers the TAS/NSW hydro peakers KAREEYA1–4, POAT110 and FISHER (headwater effects, above) plus gas units **BW02, OSB-AG and QPS3 under review**. Remaining single-month CF > 1.0 instances on fossil and other hydro generators (BW01, LYA1/3/4, YWPS2/3, etc.) are transient events — brief SCADA overshoots or unusual dispatch conditions — and do not warrant overrides.

---

## Known Limitations

- **Revenue is 100% merchant assumption**: Does not include PPA, FCAS, or LGC income — useful as a stress-test floor, not actual revenue
- **Battery revenue is gross discharge revenue**: SCADA is clipped at zero, so a battery's revenue is what it earned discharging; what it paid to charge is not netted (Aug 2026 fleet: $49.7M gross vs $29.0M net, 513 GWh out, 605 GWh in). The page says so on the revenue KPI of a battery unit or a station with a battery member, and the export's `Revenue Basis` column carries the same note
- **Curtailment is a proxy**: the shortfall against bid-in availability cannot separate network constraints from outages; no grid/mechanical split is published
- **Economic curtailment is estimated**: Based on RRP < $0 proxy — cannot distinguish voluntary bid-off from AEMO dispatch instructions without bid data
- **FCAS participation factors are offer-based estimates**: Derived from BIDPEROFFER_D offers (services offered, offered MW) — actual enablement, output and revenue require participant-only data. The regional FCAS price chart is regional-average by design
- **FPP-era discontinuity**: Causer-pays global FCAS factors ceased 8 June 2025; participation semantics differ before/after
- **Spreads assume perfect capture**: The Regional Price Spreads panel assumes a battery captures the full top/bottom window at the window average — real arbitrage is eroded by round-trip efficiency, state-of-charge limits and bidding. Wider durations blend mid-priced hours, so realisable spread falls monotonically with duration
- **Decile is a legacy proxy**: The ~2.4h decile option is retained for continuity with the AEMO QED benchmark, which has itself fallen sharply (2025Q2 $342 → 2026Q2 $51/MWh)
- **LGC volumes are estimated**: 1 MWh ≈ 1 LGC for eligible generators — actual creation may differ due to station use and accreditation
- **Constraint mapping is approximate**: a unit is linked to constraints through its connection point (from the MLF Tracker) and the constraint version in force each month. **Constraint data can trail the other charts**: it comes only from the monthly constraints lane (the daily lanes skip it), so it is as current as that lane's last successful run. When it ends more than two months before the newest generation month, `run_status.json` marks the `constraints` source degraded and the panel shows a "Constraint data through <month>" pill
- **MLF fallback is per-DUID and never future-dated**: revenue for a month is adjusted by that DUID's MLF for the month's financial year when one exists (`exact`); otherwise the most recent *prior* FY factor is carried (`prior-carry`, source FY recorded); a DUID with no factor at or before that FY gets **unadjusted** revenue (`unknown`), which is labelled provisional/unadjusted in every export (JSON monthly block + CSV/XLSX). A future FY's factor is never applied to historical revenue. See the `revenue_mlf_status` / `revenue_mlf_source_fy` / `revenue_mlf_value` arrays in each generator's JSON.
- **Data lag**: AEMO's monthly archive lands 12–28 days after month end; the 2-month reprocessing window accounts for this
- **Prudential data gap**: AEMO's own credit and prudential data is participant-only; this dashboard approximates credit exposure from public market data (see `docs/FUTURE_DATA_SOURCES.md`)
