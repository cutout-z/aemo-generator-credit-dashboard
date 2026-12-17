"""A dated cap line on a unit page, only where the published row says so.

The owner asked for a narrow replacement of the removed summary line: on a unit page only,
the months in which an upper limit on the unit's own output bound, with the hours in each,
against the capacity the page header uses. A row counts only by a strict reading of its
published ID (the unit's DUID as a whole part) and description (one figure, no condition,
no other unit, no charge side, the ID's figure). Everything else shows nothing.

The rows are the published constraint rows for the units and stations below
(fixtures/unit_cap_rows.json), with the index entries of their stations.
"""

import json
import re
from pathlib import Path

import pytest

from tests.page_js import PAGE, run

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
    return re.sub(r"<[^>]+>", "", html).replace("&amp;", "&").replace("&#39;", "'")


def test_wambowf2_names_the_one_month_its_cap_bound():
    # C_Q_WAMBOWF2_099 bound only in Oct 2026, 1 of the 7 months in the unit's constraint window.
    html = _box(DOCS["WAMBOWF2"])
    assert "data-unit-cap" in html
    assert _text(html) == (
        "Capped at 99.2 MW in Oct 2026 (11.7 h bound), against 254 MW registered. Source: C_Q_WAMBOWF2_099."
    )


def test_erb02_shows_its_discharge_cap_not_its_charge_hold_point():
    # #ERB02_E1 is "<= 6"; C_N_ERB02_006_L ("-6MW") is the charge side and stays out.
    assert _text(_box(DOCS["ERB02"])) == (
        "Capped at 6 MW in Aug 2026 (4.1 h bound) and Sep 2026 (22.8 h bound), against 351 MW registered. "
        "Source: #ERB02_E1."
    )


def test_several_caps_each_with_their_own_months():
    assert _text(_box(DOCS["GUSF1"])) == (
        "Capped at 5 MW in Nov 2025 (3.3 h bound) and Dec 2025 (2.7 h bound); "
        "at 47 MW in 4 months between Dec 2025 and Mar 2026 (18.0 h bound across them); "
        "at 70 MW in Mar 2026 (2.5 h bound), against 122.8 MW registered. "
        "Sources: C_Q_GUSF1_005, C_Q_GUSF1_047, C_Q_GUSF1_070."
    )


def test_a_unit_named_by_number_on_a_shared_station():
    # Wandoan Solar Farm also has WANDSF1; "Wandoan SF 2" names this unit.
    assert _text(_box(DOCS["WANDSF2"])) == (
        "Capped at 60 MW in Aug 2026 (6.9 h bound) and Sep 2026 (14.6 h bound), against 310 MW registered. "
        "Source: C_Q_WANDSF2_060."
    )


def test_a_corrected_unit_says_corrected():
    doc = json.loads(json.dumps(DOCS["WAMBOWF2"]))
    doc["capacity_override"] = {"source": "CAPACITY_OVERRIDES", "registration_list_mw": 200.0}
    assert "against 254 MW corrected." in _text(_box(doc))


@pytest.mark.parametrize("key, why", [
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
    ("#WAMBOWF2_E1", "QWAM2W.ENERGY * 1 <= 99 (Wt = 360)", 99.0),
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
