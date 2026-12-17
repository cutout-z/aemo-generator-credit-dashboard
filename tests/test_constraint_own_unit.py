"""Constraint panel: unit caps named for the station are the unit's own (credit-20261217-48).

The page matched a constraint to the unit only when its ID contained the DUID, so
YATSF1's V_YATPSF_FLT_25 ("Limit Yatpool solar farm upper limit to 25 MW", 735 h) was
classed System, and the summary called the most binding constraint "network context
rather than a unit-specific limit". BRNDBES1's hold point C_Q_BRBESS1_205_G (ID uses
BRBESS1) fell to the same sentence. Descriptions here are the published ones.
"""

import json

from tests.page_js import run

FUNCS = ["constraintMemberDuids", "constraintReferencesOwnUnit", "constraintStationStem",
         "constraintUnitCap", "constraintIsOwn", "constraintClass", "constraintSummaryHTML"]
PRELUDE = "const esc = s => String(s);"


def doc(duid, station, cap, rows, **extra):
    d = {"duid": duid, "station_name": station, "capacity_mw": cap,
         "constraints": {"top_constraints": [{"id": i, "description": t, "total_hours": h} for i, t, h in rows]}}
    d.update(extra)
    return d


YATSF1 = doc("YATSF1", "Yatpool Solar Farm", 94.0, [
    ("N>>NIL_060_051", "Out= Nil, avoid O/L Jindera to Wodonga (60) 330kV line using 15 mins rating on trip of Wagga to Lower Tumut (051) 330kV line, Feedback", 1628.8),
    ("V_YATPSF_FLT_25", "Limit Yatpool solar farm upper limit to 25 MW to manage post contingent voltage oscillation", 735.3),
])
BRNDBES1 = doc("BRNDBES1", "Brendale BESS", 215.0, [
    ("C_Q_BRBESS1_205_G", "Commissioning / hold point constraint for Brendale BESS BDU of 205 MW - HP2", 0.8),
])
CROWLWF1 = doc("CROWLWF1", "Crowlands Wind Farm", 80.0, [
    ("F_I+GFT_TG_R60", "Out = Nil, Raise 60 sec requirement for a Network Event - loss of Waubra, Ararat, Crowlands, Bulgana and Murra Warra wind farms due to operation of GFT", 1477.5),
    ("V_CWWF_FLT_0", "Limit Crowlands Wind Farm upper limit to 0 MW to manage post contingent voltage oscillation", 597.7),
])
ARWF1 = doc("ARWF1", "Ararat Wind Farm", 241.6, [
    ("F_I+GFT_TG_R60", "Out = Nil, Raise 60 sec requirement for a Network Event - loss of Waubra, Ararat, Crowlands, Bulgana and Murra Warra wind farms due to operation of GFT", 1477.5),
    ("V_NWVIC_GFT1_750", "Limit total output of Ararat, Crowlands, Bulgana, Murra Warra 1 & 2 and Waubra wind farms to 750 MW", 366.5),
])
WRSF1 = doc("WRSF1", "White Rock Solar Farm", 20.0, [
    ("N_WRWSF_055", "White Rock wind farm and White Rock solar farm upper limit of 55 MW", 85.3),
])
CLARESF1 = doc("CLARESF1", "Clare Solar Farm", 100.0, [
    ("Q:NIL_CS", "Out = Nil, CQ-SQ transient stability limit (upper limit of 2100MW)", 70.0),
])


def classes(d):
    return run(FUNCS, f"(() => {{ const d = {json.dumps(d)}; return d.constraints.top_constraints.map(c => constraintClass(d, c)); }})()", PRELUDE)


def summary(d):
    return run(FUNCS, f"constraintSummaryHTML({json.dumps(d)}, 'Oct 2026')", PRELUDE)


def test_station_named_unit_cap_is_own_unit_and_reaches_the_summary():
    assert classes(YATSF1) == ["System", "Own unit"]
    s = summary(YATSF1)
    assert "near 25 MW (735.3h bound) vs 94 MW nameplate" in s
    assert "network context" not in s


def test_hold_point_whose_id_uses_another_abbreviation_is_own_unit():
    assert classes(BRNDBES1) == ["Own unit"]
    s = summary(BRNDBES1)
    assert "±205 MW (0.8h bound) vs 215 MW nameplate" in s
    assert "network context" not in s


def test_zero_mw_cap_counts_only_its_own_hours():
    assert classes(CROWLWF1) == ["System", "Own unit"]
    assert "near 0 MW (597.7h bound)" in summary(CROWLWF1)


def test_a_group_cap_and_a_mention_in_a_list_are_not_own_unit():
    # Ararat is named in both descriptions, but neither caps Ararat alone.
    assert classes(ARWF1) == ["System", "System"]
    s = summary(ARWF1)
    assert s.startswith("<b>Most binding system constraint (through Oct 2026):</b>")
    # The page no longer asserts what it cannot know.
    assert "rather than a unit-specific limit" not in s
    assert "No constraint in this list caps this unit by its DUID or station name" in s


def test_shared_cap_is_own_but_not_compared_with_one_units_nameplate():
    assert classes(WRSF1) == ["Own unit"]
    s = summary(WRSF1)
    assert s.startswith("<b>Own-unit constraints")
    assert "nameplate" not in s


def test_a_regional_limit_quoting_upper_limit_is_system():
    assert classes(CLARESF1) == ["System"]


def test_a_portfolio_name_never_matches_a_description():
    p = doc(None, "Yatpool", 94.0, [("V_YATPSF_FLT_25", "Limit Yatpool solar farm upper limit to 25 MW", 1.0)],
            type="portfolio", duids=[])
    assert classes(p) == ["System"]
