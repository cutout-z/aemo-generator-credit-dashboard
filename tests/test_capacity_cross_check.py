"""The capacity line shows Gen Info's capacity beside the registered one (credit-20261217-4).

Capacity factor divides by the Registration List's registered capacity (Reg Cap).
For many batteries and solar farms AEMO's Generation Information register gives
a much lower figure (LIMBESS1 141 MW registered, 50 MW in Gen Info; the same
list's Max Cap is 50 MW too), so the page showed one number with no hint that a
second source disagrees. It is not a double count, so the CF basis stays; the
page now shows both, labelled, and flags a gap of 20% or more.
"""

import json

from tests.page_js import PAGE, run

FUNCS = ["capacityCrossCheck", "capacityHTML"]
PRELUDE = "const esc = v => String(v == null ? '' : v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/\"/g, '&quot;');"


def _gi(*caps, edition="2026-10"):
    return {"edition": edition, "units": [{"unit_name": f"U{i}", "capacity_mw": c} for i, c in enumerate(caps)]}


def _html(gen):
    return run(FUNCS, f"capacityHTML({json.dumps(gen)})", PRELUDE)


def test_large_gap_shows_both_and_flags_it():
    html = _html({"duid": "LIMBESS1", "capacity_mw": 141.0, "gen_info": _gi(50.0)})
    assert "141 MW" in html and "registered" in html
    assert "50 MW" in html and "Gen Info" in html
    assert "data-capacity-gap" in html
    assert "2.82" in html and "2026-10" in html


def test_gen_info_units_are_summed():
    # ERB01: Gen Info lists the battery as two rows, 0 MW and 460 MW.
    x = run(FUNCS, f"capacityCrossCheck({json.dumps({'capacity_mw': 614.6, 'gen_info': _gi(0.0, 460.0)})})", PRELUDE)
    assert x["genInfo"] == 460.0 and x["gap"] is True
    assert round(x["ratio"], 2) == 1.34


def test_gap_below_threshold_shows_both_without_flag():
    html = _html({"capacity_mw": 100.0, "gen_info": _gi(90.0)})
    assert "90 MW" in html and "Gen Info" in html
    assert "data-capacity-gap" not in html


def test_registered_below_gen_info_is_flagged_too():
    x = run(FUNCS, f"capacityCrossCheck({json.dumps({'capacity_mw': 4.0, 'gen_info': _gi(12.0)})})", PRELUDE)
    assert x["gap"] is True


def test_no_gen_info_or_no_capacity():
    assert _html({"capacity_mw": 58.0}) == '58 MW <span class="text-faint">registered</span>'
    assert _html({"capacity_mw": 58.0, "gen_info": _gi(None)}) == '58 MW <span class="text-faint">registered</span>'
    assert _html({"capacity_mw": None, "gen_info": _gi(50.0)}) == "N/A"


def test_identity_card_uses_the_cross_check():
    page = PAGE.read_text()
    # The index row has no Gen Info block, so the line is redrawn from the unit's file.
    assert "getElementById('genCapacity').innerHTML = capacityHTML(data)" in page


def test_cf_tooltip_promises_the_flag_only_where_the_page_draws_it():
    # Station and portfolio files carry no Gen Info block, so their capacity line has no flag;
    # the CF methodology said "the capacity line above flags it" on every page.
    station = {"type": "station", "capacity_mw": 620.0, "duids": ["A1", "A2"]}
    assert "data-capacity-gap" not in _html(station)
    page = PAGE.read_text()
    assert "On a unit’s page, when AEMO’s Generation Information register differs" in page
    assert "station and portfolio pages make no such comparison" in page


def test_registered_capacity_is_never_called_nameplate_beside_the_card():
    # The identity card says "141 MW registered"; the CF formula, the portfolio copy and the
    # export called the same figure nameplate, which Gen Info's capacity is closer to.
    page = PAGE.read_text()
    assert "CF = MWh_actual / (MW_registered × hours_in_month)" in page
    assert "Σ registered MW × hours" in page
    for old in ("MW_nameplate", "'Nameplate (MW)'", "MW nameplate`", "Nameplate of non-battery units",
                "largest by nameplate", "over the nameplate of the units"):
        assert old not in page, old
    row = run(["revenueBasisNote", "buildInfoRows"], """buildInfoRows({duid: 'LIMBESS1', capacity_mw: 141})""")[0]
    assert row["Registered Capacity (MW)"] == 141
    assert "Nameplate (MW)" not in row
