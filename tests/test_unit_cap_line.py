"""A dated cap line on a unit page, only where the published row says so.

The owner asked for a narrow replacement of the removed summary line: on a unit page only,
the months in which an upper limit on the unit's own output bound, with the hours in each,
against the capacity the page header uses. A row counts only when its published ID names the
DUID as a whole part and carries the MW figure itself (a hold point or a ZERO limit), and its
description agrees (one figure, no condition, no other unit, no charge side). #<DUID>_E<n>
energy limits never count: AEMO keeps one such ID while its limit changes and only the newest
description is published, so their months cannot be tied to one figure. Everything else shows
nothing, and every line shown must fit the unit's own generation month by month.

The rows are the published constraint rows for the units and stations below
(fixtures/unit_cap_rows.json), with the index entries of their stations.
"""

import json
import re
from pathlib import Path

import pytest

from tests.page_js import PAGE, function_source, run

GENERATORS = Path(__file__).resolve().parent.parent / "docs" / "data" / "generators"
FIXTURE = json.loads((Path(__file__).resolve().parent / "fixtures" / "unit_cap_rows.json").read_text())
DOCS, INDEX = FIXTURE["docs"], FIXTURE["index"]

HELPERS = [
    "constraintLagMonth",
    "constraintMemberDuids",
    "constraintReferencesOwnUnit",
    "fmtMonth",
    "fmtMonthLong",
    "unitCapLimit",
    "unitCapRows",
    "unitCapMonths",
    "unitCapHTML",
]

# The page's esc(), which the brace matcher in page_js cannot extract (its regex holds quotes).
ESC = re.search(r"function esc\(v\) \{\n.*\n\}", PAGE.read_text()).group(0)


def _box(doc: dict, index=INDEX, asof=None) -> str:
    page = PAGE.read_text()
    start = page.index("// Binding network constraints")
    block = page[start: page.index("// Horizontal bar chart", start)] + "}"
    prelude = (
        "const MONTH_ABBR = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];\n"
        + ESC + "\n"
        "const els = {};\n"
        "const document = {getElementById: (id) => (els[id] = els[id] || {id, style: {}, innerHTML: ''})};\n"
        f"const constraintsAsof = {json.dumps(asof)};\n"
        f"const generators = {json.dumps(index)};\n"
        f"const data = {json.dumps(doc)};\n"
    )
    funcs = [f for f in HELPERS if f"function {f}(" in page]
    return run(funcs, "(() => { " + block + " ; return els.constraintSummaryBox.innerHTML; })()", prelude)


def _text(html: str) -> str:
    return re.sub(r"<[^>]+>", "", html).replace("&amp;", "&").replace("&#39;", "'").replace("\xa0", " ")


def test_wambowf2_names_the_one_month_its_cap_bound():
    # C_Q_WAMBOWF2_099 bound only in Oct 2026, 1 of the 7 months in the unit's constraint window.
    html = _box(DOCS["WAMBOWF2"])
    assert "data-unit-cap" in html
    assert _text(html) == (
        "Own cap of 99.2 MW bound in Oct 2026 (11.7 h), against 254 MW registered. Source: C_Q_WAMBOWF2_099."
    )


def test_erb02_has_no_line():
    # #ERB02_E1 ("<= 6") is an energy-limit ID whose limit AEMO changes under the same ID;
    # C_N_ERB02_006_L ("-6MW") is the charge side. Neither is a cap this line can date.
    assert "data-unit-cap" not in _box(DOCS["ERB02"])


def test_several_caps_each_with_their_own_months():
    assert _text(_box(DOCS["GUSF1"])) == (
        "Own caps of 5 MW bound in Nov 2025 (3.3 h) and Dec 2025 (2.7 h); "
        "of 47 MW bound in Dec 2025 (5.1 h), Jan 2026 (5.9 h), Feb 2026 (3.5 h) and Mar 2026 (3.5 h); "
        "of 70 MW bound in Mar 2026 (2.5 h), against 122.8 MW registered. "
        "Sources: C_Q_GUSF1_005, C_Q_GUSF1_047, C_Q_GUSF1_070."
    )


def test_more_than_three_months_are_listed_when_the_line_is_short():
    # One cap bound in 5 of 7 months: every month is named, with no span that would hide the gap.
    doc = json.loads(json.dumps(DOCS["WAMBOWF2"]))
    hm = doc["constraints"]["heatmap"]
    months = hm["months"] = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06", "2026-07"]
    hrs = [0.0] * len(months)
    for i in (0, 1, 2, 3, 5):
        hrs[i] = 1.0
    hm["constraints"]["C_Q_WAMBOWF2_099"] = hrs
    for row in doc["constraints"]["top_constraints"]:
        if row["id"] == "C_Q_WAMBOWF2_099":
            row["total_hours"] = 5.0
    text = _text(_box(doc))
    named = [m for m, h in zip(months, hrs) if h]
    assert "months, latest" not in text and " between " not in text
    assert text.count("(1.0 h)") == 5, (named, text)


def test_a_line_past_two_lines_gives_a_count_and_the_latest_month():
    # Twenty-four months listed would run past two lines: count and latest month, never a bare span.
    doc = json.loads(json.dumps(DOCS["WAMBOWF2"]))
    hm = doc["constraints"]["heatmap"]
    months = hm["months"] = [f"2025-{m:02d}" for m in range(1, 13)] + [f"2026-{m:02d}" for m in range(1, 13)]
    hrs = [1.0] * len(months)
    hm["constraints"]["C_Q_WAMBOWF2_099"] = hrs
    for row in doc["constraints"]["top_constraints"]:
        if row["id"] == "C_Q_WAMBOWF2_099":
            row["total_hours"] = 24.0
    assert _text(_box(doc)) == (
        "Own cap of 99.2 MW bound in 24 months, latest Dec 2026 (24.0 h in all), against 254 MW registered. "
        "Source: C_Q_WAMBOWF2_099."
    )


def test_a_zero_cap_says_night_hours_can_count():
    # Q_WANDSF1_ZERO: hours at 0 MW can include night, when a solar farm makes nothing anyway.
    html = _box(DOCS["WANDSF1"])
    assert _text(html).startswith("Own cap of 0 MW bound in ")
    assert "night on a solar farm" in html


def test_a_unit_named_by_number_on_a_shared_station():
    # Wandoan Solar Farm also has WANDSF1; "Wandoan SF 2" names this unit.
    assert _text(_box(DOCS["WANDSF2"])) == (
        "Own cap of 60 MW bound in Aug 2026 (6.9 h) and Sep 2026 (14.6 h), against 310 MW registered. "
        "Source: C_Q_WANDSF2_060."
    )


def test_a_corrected_unit_says_corrected():
    doc = json.loads(json.dumps(DOCS["WAMBOWF2"]))
    doc["capacity_override"] = {"source": "CAPACITY_OVERRIDES", "registration_list_mw": 200.0}
    assert "against 254 MW corrected." in _text(_box(doc))


@pytest.mark.parametrize("key, why", [
    ("ERB02", "#ERB02_E1 is an energy-limit ID; C_N_ERB02_006_L is the charge side"),
    ("GPWFEST3", "#GPWFEST3_E1: AEMO raised the limit under one ID; months before generation began"),
    ("SMFBESS2", "only a charge-side hold point (C_S_SMFBESS2_080_L, -80 MW)"),
    ("BRNDBES1", "C_Q_BRBESS1_205_G does not name the DUID BRNDBES1"),
    ("GPWFWST2", "#GPWFWST2_E1 has two limits (5 and 126 MW); C_V_GPWFWST_012 names the farm"),
    ("DUNDWF2", "V_DUNDWF1_2_3_168 is a limit on units 1 + 2 + 3"),
    ("GSTONE4", "NSA_Q_GSTONE34_* are lower limits on units 3 + 4"),
    ("SNB01", "'Supernode BESS BDU' names the station, which SNB02 shares"),
    ("station_Wandoan_Solar_Farm", "a station page"),
    ("station_Dundonnell_Wind_Farm", "a station page"),
])
def test_no_line_unless_the_row_is_this_units_own_cap(key, why):
    assert "data-unit-cap" not in _box(DOCS[key]), why


def test_no_index_reads_every_unit_as_sharing_its_station():
    # Without the index, a hold point must carry the unit's number: WANDSF2's does, GUSF1's do not.
    assert "data-unit-cap" in _box(DOCS["WANDSF2"], index=[])
    assert "data-unit-cap" not in _box(DOCS["GUSF1"], index=[])


def test_the_lag_pill_stays_beside_the_line():
    html = _box(DOCS["WAMBOWF2"], asof="2026-03")  # generation runs past 2026-05
    assert "data-constraints-lag" in html and "data-unit-cap" in html
    assert html.index("data-constraints-lag") < html.index("data-unit-cap")


LIMIT_CASES = [
    # (id, description, expected MW or None)
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 2 wind farm of +99.2 MW - HP1", 99.2),
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 2 wind farm of +120 MW - HP1", None),
    ("C_Q_WAMBOWF2_099", "", None),
    ("C_Q_WAMBOWF2_099_L", "Commissioning / hold point constraint for Wambo 2 wind farm of -99 MW - HP1", None),
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 2 wind farm of 99 MW if Haughton is off", None),
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 1 and 2 wind farm of 99 MW - HP1", None),
    ("#WAMBOWF2_E1", "QWAM2W.ENERGY * 1 <= 99 (Wt = 360)", None),
    ("#WAMBOWF2_E", "QWAM2W.ENERGY * 1 <= 0 (Wt = 360)", None),
    ("#WAMBOWF2_E1", "QWAM2W.ENERGY * 1 >= 99 (Wt = 360)", None),
    ("#WAMBOWF2_E1", "QWAM2W.ENERGY * 1 = 99 (Wt = 755)", None),
    ("#WAMBOWF2_E1", "QWAM2W.ENERGY * 1 + QWAM1W.ENERGY * 1 <= 99 (Wt = 360)", None),
    ("Q_WAMBOWF2_ZERO", "Wambo 2 wind farm upper limit of 0 MW", 0.0),
    ("V_WAMBOWF1_2_168", "Discretionary upper limit on Wambo WF (1 + 2) generation of 168 MW", None),
    ("C_Q_WAMBOWF22_099", "Commissioning / hold point constraint for Wambo 22 wind farm of 99 MW - HP1", None),
]


@pytest.mark.parametrize("cid, desc, mw", LIMIT_CASES)
def test_the_strict_reading_of_id_and_description(cid, desc, mw):
    if "function unitCapLimit(" not in PAGE.read_text():
        pytest.fail("the page has no strict cap reading (unitCapLimit)")
    got = run(["unitCapLimit"], f"unitCapLimit({{duid: 'WAMBOWF2'}}, true, {json.dumps(cid)}, {json.dumps(desc)})")
    assert got == mw


# Every line shown must fit the unit's own output: a binding upper limit holds dispatch at the
# cap, so in each month listed, cap MW x hours bound is energy the unit made in that month.
# Tolerance: 5% of the month's generation plus 1 MWh. A zero cap needs no energy. A month
# with no published generation counts as 0 MWh.
FIT_TOLERANCE = 0.05
FIT_SLACK_MWH = 1.0


def test_every_line_on_every_unit_page_fits_the_units_generation():
    page = PAGE.read_text()
    if "function unitCapRows(" not in page:
        pytest.fail("the page has no cap line (unitCapRows)")
    funcs = [f for f in HELPERS if f"function {f}(" in page]
    prelude = (
        "const MONTH_ABBR = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];\n"
        + ESC + "\n"
        "const fs = require('fs'), path = require('path');\n"
        f"const DIR = {json.dumps(str(GENERATORS))};\n"
        "const index = JSON.parse(fs.readFileSync(path.join(DIR, '..', 'index.json'), 'utf8'));\n"
    )
    expr = (
        "(() => { const out = {shown: 0, misfits: []};"
        " for (const f of fs.readdirSync(DIR).sort()) { if (!f.endsWith('.json')) continue;"
        "  const d = JSON.parse(fs.readFileSync(path.join(DIR, f), 'utf8'));"
        "  if (!unitCapHTML(d, index)) continue; out.shown++;"
        "  const mo = (d.monthly && d.monthly.months) || [], gen = (d.monthly && d.monthly.generation_mwh) || [];"
        "  for (const c of unitCapRows(d, index)) for (const m of c.months) {"
        "   const i = mo.indexOf(m.month), g = i < 0 ? 0 : (Number(gen[i]) || 0), need = c.mw * m.hours;"
        f"   if (need > g * (1 + {FIT_TOLERANCE}) + {FIT_SLACK_MWH}) out.misfits.push([f.slice(0, -5), c.id, m.month, +need.toFixed(1), g]); }}"
        " } return out; })()"
    )
    got = run(funcs, expr, prelude)
    assert got["shown"] > 0
    assert got["misfits"] == [], f"{len(got['misfits'])} months where cap x hours exceeds generation: {got['misfits'][:10]}"
