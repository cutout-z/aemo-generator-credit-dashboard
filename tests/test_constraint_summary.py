"""The constraint panel's summary line claims only what the table shows (credit-20261217-48).

The line compared a hold point's MW with the page's capacity ("own hold-point constraints
bound output near ±50 MW vs 400 MW nameplate ... Full-nameplate output was not reachable"),
which on a station page set one member's cap against the whole station, and when no ID
named the unit it called the top constraint "network context rather than a unit-specific
limit", which its description can contradict (YATSF1's 25 MW Yatpool limit). Two review
rounds failed attempts to infer from the description whose limit a row is. The line now
counts the listed constraints whose ID names the unit (or, on a station or portfolio page,
which member each names) and their hours, and leaves what a limit caps to the description.
"""

import json
import re

from tests.page_js import PAGE, run

PRELUDE = "const esc = v => String(v == null ? '' : v).replace(/&/g, '&amp;').replace(/</g, '&lt;');"


def _funcs():
    # Every constraint helper the page defines, so the same test reads older pages too.
    return sorted(set(re.findall(r"^function (constraint\w+)\(", PAGE.read_text(), re.M)))


def _summary(doc, window="Oct 2026"):
    return run(_funcs(), f"constraintSummaryHTML({json.dumps(doc)}, {window!r})", PRELUDE)


def _text(html):
    return re.sub(r"<[^>]+>", "", html)


HOLD_POINT = {"id": "C_V_EXA1_050", "description": "Hold point: limit EXA1 to 50 MW", "total_hours": 120.0}
NETWORK = {"id": "V>>NIL_LINE_A", "description": "Out = NIL, avoid O/L on line A", "total_hours": 300.0}
STATION = {
    "type": "station", "station_name": "Example Station", "duids": ["EXA1", "EXB1"], "capacity_mw": 400.0,
    "constraints": {"top_constraints": [NETWORK, HOLD_POINT]},
}
CLAIMS = ("nameplate", "not reachable", "held output", "bound output near", "network context",
          "unit-specific", "system constraint", "Historical binding exposure")


def test_a_station_page_makes_no_whole_station_cap_claim_from_one_members_row():
    text = _text(_summary(STATION))
    for claim in CLAIMS:
        assert claim not in text, claim
    assert "400" not in text  # the station's MW is never set against a member's cap
    assert "this unit" not in text
    assert "1 of the 2 constraints listed has an ID naming a member unit: EXA1 in 1 (120.0 h)" in text
    assert "(through Oct 2026)" in text


def test_a_unit_page_counts_the_ids_naming_it_and_claims_no_cap():
    unit = {"duid": "EXA1", "capacity_mw": 200.0, "constraints": {"top_constraints": [NETWORK, HOLD_POINT]}}
    text = _text(_summary(unit))
    for claim in CLAIMS:
        assert claim not in text, claim
    assert "1 of the 2 constraints listed has an ID naming EXA1; its rows sum to 120.0 h bound." in text
    assert "its description says what it limits" in text


def test_no_id_naming_the_unit_says_so_and_judges_nothing():
    # YATSF1: its 25 MW Yatpool limit is named only in the description.
    yatpool = {"id": "V_YATPSF_FLT_25", "description": "Limit Yatpool solar farm upper limit to 25 MW",
               "total_hours": 735.3}
    text = _text(_summary({"duid": "YATSF1", "constraints": {"top_constraints": [yatpool, NETWORK]}}))
    for claim in CLAIMS:
        assert claim not in text, claim
    assert "none of the 2 constraints listed has an ID naming YATSF1." in text


def test_a_split_id_counts_once_with_all_its_hours():
    rows = [{"id": "#GPWFWST2_E1", "description": "VGP22G.ENERGY * 1 <= 5 (Wt = 360)", "total_hours": 216.7},
            {"id": "#GPWFWST2_E1", "description": "VGP22G.ENERGY * 1 <= 126 (Wt = 360)", "total_hours": 40.4},
            NETWORK]
    text = _text(_summary({"duid": "GPWFWST2", "constraints": {"top_constraints": rows}}))
    assert "1 of the 2 constraints listed has an ID naming GPWFWST2; its rows sum to 257.1 h bound." in text


def test_a_portfolio_names_members_not_this_unit():
    doc = {**STATION, "type": "portfolio", "duids": ["EXA1", "EXB1", "OTHER1"]}
    text = _text(_summary(doc))
    assert "a member unit: EXA1" in text and "this unit" not in text


def test_the_member_named_is_the_longest_match():
    doc = {"duids": ["GPWFWST1", "GPWFWST10"]}
    assert run(_funcs(), "constraintNamedMember(" + json.dumps(doc) + ", '#GPWFWST10_E1')") == "GPWFWST10"
    assert run(_funcs(), "constraintNamedMember(" + json.dumps(doc) + ", 'V>>NIL_LINE_A')") is None


def test_station_export_names_the_member():
    rows = run(_funcs() + ["buildConstraintRows"], f"buildConstraintRows({json.dumps(STATION)})", PRELUDE)
    assert [r["Member Named"] for r in rows] == ["", "EXA1"]
    assert [r["Classification"] for r in rows] == ["System", "Own unit"]
    unit = run(_funcs() + ["buildConstraintRows"],
               f"buildConstraintRows({json.dumps({**STATION, 'duids': None, 'duid': 'EXA1'})})", PRELUDE)
    assert "Member Named" not in unit[0]


def test_the_page_wires_the_line_and_drops_the_cap_sentence():
    page = PAGE.read_text()
    assert "constraintSummaryHTML(data, constraintWindowLabel(data))" in page
    for gone in ("Full-nameplate output was not reachable", "network context rather than a unit-specific limit",
                 "own hold-point constraints bound output near"):
        assert gone not in page
