"""A dated cap line on a unit page, only where the published row says so.

The owner asked for a narrow replacement of the removed summary line: on a unit page only,
the months in which an upper limit on the unit's own output bound, with the hours in each.
A row counts only when its published ID names the DUID as a whole part and carries the MW
figure itself (a hold point or a ZERO limit), and its description agrees (one figure, no
condition, no other unit, no charge side). #<DUID>_E<n> energy limits never count: AEMO keeps
one such ID while its limit changes and only the newest description is published.

The page then keeps a cap only when it is at most 90% of the smaller of registered and Gen
Info capacity, its ID has one row whose heatmap hours match it, and cap MW x hours bound fits
the unit's generation in every month listed. A cap that fails any of these is not shown, so
new published data can hide a line but never fails these tests: exact expectations use the
fixture (real published rows in fixtures/unit_cap_rows.json) or synthetic rows, and the one
test over every published file only checks what the page code guarantees.

Each guard has a test that fails when the guard is removed (marked "guard:").
"""

import json
import re
from pathlib import Path

import pytest

from tests.page_js import PAGE, run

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
    "unitCapBasis",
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


def _synthetic(cid, desc, months, hours, gen, capacity=254.0, duid="WAMBOWF2", fuel="Wind", total=None, rows=None):
    """A unit doc with one constraint row; the index holds only this unit (no siblings)."""
    doc = {
        "duid": duid, "station_name": "Test Station", "capacity_mw": capacity, "fuel_category": fuel,
        "monthly": {"months": list(gen), "generation_mwh": list(gen.values())},
        "constraints": {
            "top_constraints": rows if rows is not None else [
                {"id": cid, "description": desc, "total_hours": sum(hours) if total is None else total}],
            "heatmap": {"months": months, "constraints": {cid: hours}},
        },
    }
    return doc, [{"duid": duid, "station_name": "Test Station"}]


HOLD = "Commissioning / hold point constraint for Wambo 2 wind farm of +99.2 MW - HP1"
PLENTY = {"2026-01": 5000.0, "2026-02": 5000.0, "2026-03": 5000.0}


def test_wambowf2_names_the_one_month_its_cap_bound():
    # C_Q_WAMBOWF2_099 bound only in Oct 2026; Gen Info (248 MW) is below registered (254 MW).
    assert _text(_box(DOCS["WAMBOWF2"])) == (
        "Own cap of 99.2 MW bound in Oct 2026 (11.7 h), against 248 MW Gen Info. Source: C_Q_WAMBOWF2_099."
    )


def test_several_caps_each_with_their_own_months():
    assert _text(_box(DOCS["GUSF1"])) == (
        "Own caps of 5 MW bound in Nov 2025 (3.3 h) and Dec 2025 (2.7 h); "
        "of 47 MW bound in Dec 2025 (5.1 h), Jan 2026 (5.9 h), Feb 2026 (3.5 h) and Mar 2026 (3.5 h); "
        "of 70 MW bound in Mar 2026 (2.5 h), against 122.8 MW registered. "
        "Sources: C_Q_GUSF1_005, C_Q_GUSF1_047, C_Q_GUSF1_070."
    )


def test_ldbess1_keeps_its_375_mw_cap_against_gen_info():
    # Registered 755.1 MW, Gen Info 500 MW: the 500 MW hold point is not a cap below capacity.
    assert _text(_box(DOCS["LDBESS1"])) == (
        "Own cap of 375 MW bound in May 2026 (1.2 h), against 500 MW Gen Info. Source: C_N_LDBESS1_375_G."
    )


def test_a_unit_named_by_number_on_a_shared_station():
    # Wandoan Solar Farm also has WANDSF1; "Wandoan SF 2" names this unit.
    assert _text(_box(DOCS["WANDSF2"])) == (
        "Own cap of 60 MW bound in Aug 2026 (6.9 h) and Sep 2026 (14.6 h), against 240 MW Gen Info. "
        "Source: C_Q_WANDSF2_060."
    )


def test_a_corrected_unit_without_gen_info_says_corrected():
    doc = json.loads(json.dumps(DOCS["WAMBOWF2"]))
    doc.pop("gen_info", None)
    doc["capacity_override"] = {"source": "CAPACITY_OVERRIDES", "registration_list_mw": 200.0}
    assert "against 254 MW corrected." in _text(_box(doc))


def test_a_solar_zero_cap_says_its_hours_can_include_night():
    html = _box(DOCS["LANCSF1"])
    assert _text(html) == (
        "Own caps of 0 MW bound in Mar 2026 (445.9 h), hours that can include night; "
        "of 40 MW bound in Oct 2026 (12.8 h), against 94 MW registered. "
        "Sources: C_V_LANCSF1_ZERO, C_V_LANCSF1_040."
    )
    assert "night, when a solar farm makes nothing" in html


def test_a_battery_zero_cap_makes_no_night_claim():
    html = _box(DOCS["DALNTH1"])
    assert _text(html) == (
        "Own cap of 0 MW bound in Mar 2026 (4.2 h), against 30 MW registered. Source: S_DALNTH1_LE_ZERO."
    )
    assert "night" not in html


def test_more_than_three_months_are_listed_when_the_line_is_short():
    # One cap bound in 5 of 7 months: every month is named, the gap (Jun) kept.
    months = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06", "2026-07"]
    hours = [1.0, 1.0, 1.0, 1.0, 0.0, 1.0, 0.0]
    doc, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, months, hours, {m: 5000.0 for m in months})
    text = _text(_box(doc, index=index))
    assert "months, latest" not in text and " between " not in text
    assert text.count("(1.0 h)") == 5 and "Jun 2026 (1.0 h)" in text and "May 2026" not in text


def test_a_line_past_two_lines_gives_a_count_and_the_latest_month():
    months = [f"2025-{m:02d}" for m in range(1, 13)] + [f"2026-{m:02d}" for m in range(1, 13)]
    doc, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, months, [1.0] * 24, {m: 5000.0 for m in months})
    assert _text(_box(doc, index=index)) == (
        "Own cap of 99.2 MW bound in 24 months, latest Dec 2026 (24.0 h in all), against 254 MW registered. "
        "Source: C_Q_WAMBOWF2_099."
    )


@pytest.mark.parametrize("key, why", [
    ("ERB02", "#ERB02_E1 is an energy-limit ID; C_N_ERB02_006_L is the charge side"),
    ("GPWFEST3", "#GPWFEST3_E1: AEMO raised the limit under one ID; months before generation began"),
    ("SMFBESS2", "only a charge-side hold point (C_S_SMFBESS2_080_L, -80 MW)"),
    ("BRNDBES1", "C_Q_BRBESS1_205_G does not name the DUID BRNDBES1"),
    ("GPWFWST2", "#GPWFWST2_E1 is an energy-limit ID; C_V_GPWFWST_012 names the farm, not this unit"),
    ("DUNDWF2", "V_DUNDWF1_2_3_168 is a limit on units 1 + 2 + 3"),
    ("GSTONE4", "NSA_Q_GSTONE34_* are lower limits on units 3 + 4"),
    ("SNB01", "'Supernode BESS BDU' does not carry the unit's number, and SNB02 exists"),
    ("ERB01", "'Eraring BESS' does not carry the unit's number, and ERB02 exists; 460 MW is Gen Info"),
    ("SNB02", "260 MW against 259.9 MW Gen Info is not below capacity"),
    ("BUNGAMB1", "150 MW against 150 MW Gen Info is not below capacity"),
    ("station_Wandoan_Solar_Farm", "a station page"),
    ("station_Dundonnell_Wind_Farm", "a station page"),
])
def test_no_line_unless_the_row_is_this_units_own_cap(key, why):
    assert "data-unit-cap" not in _box(DOCS[key]), why


def test_guard_a_cap_must_be_at_most_90_percent_of_the_smaller_capacity():
    # WILLBES1: 5 MW stays; its 250 MW hold point against 262 MW registered does not.
    text = _text(_box(DOCS["WILLBES1"]))
    assert text.startswith("Own cap of 5 MW bound in ") and "250 MW" not in text
    months = ["2026-01"]
    near, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, months, [1.0], {"2026-01": 5000.0}, capacity=105.0)
    assert "data-unit-cap" not in _box(near, index=index)  # 99.2 > 0.9 x 105
    ok, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, months, [1.0], {"2026-01": 5000.0}, capacity=111.0)
    assert "data-unit-cap" in _box(ok, index=index)  # 99.2 <= 0.9 x 111


def test_guard_the_sibling_rule_treats_erb01_and_snb01_alike():
    # Both IDs name one DUID and carry the MW figure; neither description carries the unit's
    # number, and each has a sibling by DUID stem (ERB02, SNB02). With capacity out of the way,
    # neither shows; drop the sibling from the index and both would.
    for key, sib in (("ERB01", "ERB02"), ("SNB01", "SNB02")):
        doc = json.loads(json.dumps(DOCS[key]))
        doc.pop("gen_info", None)
        doc["capacity_mw"] = 5000.0
        doc["monthly"]["generation_mwh"] = [1e6] * len(doc["monthly"]["months"])
        assert "data-unit-cap" not in _box(doc), key
        alone = [g for g in INDEX if g.get("duid") != sib]
        assert "data-unit-cap" in _box(doc, index=alone), key


def test_no_index_reads_every_unit_as_sharing_its_station():
    # Without the index, a hold point must carry the unit's number: WANDSF2's does, GUSF1's do not.
    assert "data-unit-cap" in _box(DOCS["WANDSF2"], index=[])
    assert "data-unit-cap" not in _box(DOCS["GUSF1"], index=[])


def test_guard_one_row_per_id():
    # A second row under the same ID is another limit whose hours the heatmap cannot separate.
    rows = [{"id": "C_Q_WAMBOWF2_099", "description": HOLD, "total_hours": 2.0},
            {"id": "C_Q_WAMBOWF2_099", "description": "", "total_hours": 0.0}]
    doc, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, ["2026-01"], [2.0], {"2026-01": 5000.0}, rows=rows)
    assert "data-unit-cap" not in _box(doc, index=index)


def test_guard_heatmap_hours_must_match_the_row():
    doc, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, ["2026-01", "2026-02"], [1.0, 1.0], PLENTY, total=6.0)
    assert "data-unit-cap" not in _box(doc, index=index)


def test_guard_generation_too_small_for_the_cap_hides_the_line():
    # 99.2 MW x 10 h = 992 MWh bound in Feb, but the unit made 500 MWh that month.
    months = ["2026-01", "2026-02"]
    doc, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, months, [1.0, 10.0], {"2026-01": 5000.0, "2026-02": 500.0})
    assert "data-unit-cap" not in _box(doc, index=index)
    doc["monthly"]["generation_mwh"] = [5000.0, 1000.0]  # 992 MWh fits 1000 MWh
    assert "data-unit-cap" in _box(doc, index=index)


def test_guard_a_month_with_no_generation_hides_the_line():
    # Bound in Mar 2026, a month with no published generation (counts as 0 MWh).
    months = ["2026-02", "2026-03"]
    doc, index = _synthetic("C_Q_WAMBOWF2_099", HOLD, months, [1.0, 1.0], {"2026-01": 5000.0, "2026-02": 5000.0})
    assert "data-unit-cap" not in _box(doc, index=index)


def test_a_zero_cap_needs_no_generation():
    zero = "Wambo 2 wind farm upper limit of 0 MW"
    doc, index = _synthetic("Q_WAMBOWF2_ZERO", zero, ["2026-03"], [5.0], {"2026-01": 5000.0})
    assert _text(_box(doc, index=index)).startswith("Own cap of 0 MW bound in Mar 2026 (5.0 h), against")


def test_guard_output_is_escaped():
    desc = "Commissioning / hold point constraint for A&B 1 of 99 MW - HP1"
    doc, index = _synthetic("C_Q_A&B1_099", desc, ["2026-01"], [1.0], {"2026-01": 5000.0}, duid="A&B1")
    html = _box(doc, index=index)
    assert "data-unit-cap" in html
    assert "C_Q_A&amp;B1_099" in html and "C_Q_A&B1_099" not in html


def test_the_lag_pill_stays_beside_the_line():
    html = _box(DOCS["WAMBOWF2"], asof="2026-03")  # generation runs past 2026-05
    assert "data-constraints-lag" in html and "data-unit-cap" in html
    assert html.index("data-constraints-lag") < html.index("data-unit-cap")


LIMIT_CASES = [
    # (id, description, expected MW or None)
    ("C_Q_WAMBOWF2_099", HOLD, 99.2),
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 2 wind farm of +120 MW - HP1", None),
    ("C_Q_WAMBOWF2_099", "", None),
    ("C_Q_WAMBOWF2_099_L", "Commissioning / hold point constraint for Wambo 2 wind farm of -99 MW - HP1", None),
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 2 wind farm of 99 MW if Haughton is off", None),
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 1 and 2 wind farm of 99 MW - HP1", None),
    # guard: a sum of units ("1 + 2") is not this unit's cap
    ("C_Q_WAMBOWF2_099", "Commissioning / hold point constraint for Wambo 1 + 2 wind farm of 99 MW - HP1", None),
    ("#WAMBOWF2_E1", "QWAM2W.ENERGY * 1 <= 99 (Wt = 360)", None),
    ("#WAMBOWF2_E", "QWAM2W.ENERGY * 1 <= 0 (Wt = 360)", None),
    ("#WAMBOWF2_E1", "QWAM2W.ENERGY * 1 >= 99 (Wt = 360)", None),
    ("Q_WAMBOWF2_ZERO", "Wambo 2 wind farm upper limit of 0 MW", 0.0),
    # guard: the description of a ZERO ID must say zero (both forms)
    ("Q_WAMBOWF2_ZERO", "Wambo 2 wind farm upper limit of 50 MW", None),
    ("C_Q_WAMBOWF2_ZERO", "Commissioning constraint for Wambo 2 wind farm of zero MW", 0.0),
    ("C_Q_WAMBOWF2_ZERO", "Commissioning constraint for Wambo 2 wind farm of 50 MW", None),
    ("V_WAMBOWF1_2_168", "Discretionary upper limit on Wambo WF (1 + 2) generation of 168 MW", None),
    ("C_Q_WAMBOWF22_099", "Commissioning / hold point constraint for Wambo 22 wind farm of 99 MW - HP1", None),
]


@pytest.mark.parametrize("cid, desc, mw", LIMIT_CASES)
def test_the_strict_reading_of_id_and_description(cid, desc, mw):
    if "function unitCapLimit(" not in PAGE.read_text():
        pytest.fail("the page has no strict cap reading (unitCapLimit)")
    got = run(["unitCapLimit"], f"unitCapLimit({{duid: 'WAMBOWF2'}}, true, {json.dumps(cid)}, {json.dumps(desc)})")
    assert got == mw


def test_every_published_unit_page_renders_and_every_line_fits_its_generation():
    # Over every published file: the line renders without error, and every cap it names fits the
    # unit's generation (5% + 1 MWh; a 0 MW cap needs none). The page hides a cap that does not,
    # so new data can drop a line here but not fail this test; it fails only if that check is lost.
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
        "(() => { const misfits = [];"
        " for (const f of fs.readdirSync(DIR).sort()) { if (!f.endsWith('.json')) continue;"
        "  const d = JSON.parse(fs.readFileSync(path.join(DIR, f), 'utf8'));"
        "  if (!unitCapHTML(d, index)) continue;"
        "  const mo = (d.monthly && d.monthly.months) || [], gen = (d.monthly && d.monthly.generation_mwh) || [];"
        "  for (const c of unitCapRows(d, index)) for (const m of c.months) {"
        "   const i = mo.indexOf(m.month), g = i < 0 ? 0 : (Number(gen[i]) || 0), need = c.mw * m.hours;"
        "   if (need > g * 1.05 + 1) misfits.push([f.slice(0, -5), c.id, m.month, +need.toFixed(1), g]); }"
        " } return misfits; })()"
    )
    assert run(funcs, expr, prelude) == []
