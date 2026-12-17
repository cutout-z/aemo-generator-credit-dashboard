"""Constraint panel: a limit naming this unit's station is its own (credit-20261217-48).

The page matched a constraint to the unit only when its ID contained the DUID, so
YATSF1's V_YATPSF_FLT_25 ("Limit Yatpool solar farm upper limit to 25 MW", 735 h) was
classed System, and the summary called the most binding constraint "network context
rather than a unit-specific limit". BRNDBES1's hold point C_Q_BRBESS1_205_G (ID uses
BRBESS1) fell to the same sentence. The first fix still missed caps worded another way
(CATHROCK "upper limit on Cathedral Rocks windfarm <=60 MW", TUNGATIN "0 MW upper limit on
Tungatinah", Kennedy "Limit ... to 70%"), and then told the reader no constraint capped the
unit. Descriptions here are the published ones.
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from tests.page_js import function_source, run

FUNCS = ["constraintMemberDuids", "constraintReferencesOwnUnit", "constraintNameStem",
         "constraintStationStems", "constraintFleet", "constraintNorm", "constraintWord",
         "constraintLimitSubject", "constraintSubjectFuels", "constraintUnitCap",
         "constraintIsOwn", "constraintClass", "constraintCapLevels", "constraintSummaryHTML"]

# The fleet the page reads (index.json): sharing is decided from it, not from punctuation.
FLEET = [
    {"duid": "YATSF1", "station_name": "Yatpool Solar Farm", "fuel_category": "Solar"},
    {"duid": "WRSF1", "station_name": "White Rock Solar Farm", "fuel_category": "Solar"},
    {"duid": "WRWF1", "station_name": "White Rock Wind Farm", "fuel_category": "Wind"},
    {"duid": "GPWFWST1", "station_name": "Golden Plains Wind Farm West", "fuel_category": "Wind"},
    {"duid": "GPWFWST2", "station_name": "Golden Plains Wind Farm West", "fuel_category": "Wind"},
    {"duid": "DUNDWF1", "station_name": "Dundonnell Wind Farm", "fuel_category": "Wind"},
    {"duid": "DUNDWF2", "station_name": "Dundonnell Wind Farm", "fuel_category": "Wind"},
    {"duid": "DUNDWF3", "station_name": "Dundonnell Wind Farm", "fuel_category": "Wind"},
    {"duid": "ARWF1", "station_name": "Ararat Wind Farm", "fuel_category": "Wind"},
    {"duid": "CROWLWF1", "station_name": "Crowlands Wind Farm", "fuel_category": "Wind"},
    {"duid": "BULGANA1", "station_name": "Bulgana Green Power Hub", "fuel_category": "Wind"},
    {"duid": "WAUBRAWF", "station_name": "Waubra Wind Farm", "fuel_category": "Wind"},
    {"duid": "MAPS1PV1", "station_name": "Mannum - Adelaide Pipeline Pumping Station No 1, PV Units 1-6", "fuel_category": "Solar"},
    {"duid": "MAPS2PV1", "station_name": "Mannum - Adelaide Pipeline Pumping Station No 2, PV Units 1-6", "fuel_category": "Solar"},
    {"duid": "REECE2", "station_name": "Reece Power Station", "fuel_category": "Hydro"},
    {"duid": "GRANWF1", "station_name": "Granville Harbour Wind Farm", "fuel_category": "Wind"},
]
PRELUDE = "const esc = s => String(s); const generators = " + json.dumps(FLEET) + ";"


def doc(duid, station, cap, rows, **extra):
    d = {"duid": duid, "station_name": station, "capacity_mw": cap,
         "constraints": {"top_constraints": [{"id": i, "description": t, "total_hours": h} for i, t, h in rows]}}
    d.update(extra)
    return d


YATSF1 = doc("YATSF1", "Yatpool Solar Farm", 94.0, [
    ("N>>NIL_060_051", "Out= Nil, avoid O/L Jindera to Wodonga (60) 330kV line using 15 mins rating on trip of Wagga to Lower Tumut (051) 330kV line, Feedback", 1628.8),
    ("V_YATPSF_FLT_25", "Limit Yatpool solar farm upper limit to 25 MW to manage post contingent voltage oscillation", 735.3),
], fuel_category="Solar")
BRNDBES1 = doc("BRNDBES1", "Brendale BESS", 215.0, [
    ("C_Q_BRBESS1_205_G", "Commissioning / hold point constraint for Brendale BESS BDU of 205 MW - HP2", 0.8),
], fuel_category="Battery")
CROWLWF1 = doc("CROWLWF1", "Crowlands Wind Farm", 80.0, [
    ("F_I+GFT_TG_R60", "Out = Nil, Raise 60 sec requirement for a Network Event - loss of Waubra, Ararat, Crowlands, Bulgana and Murra Warra wind farms due to operation of GFT", 1477.5),
    ("V_CWWF_FLT_0", "Limit Crowlands Wind Farm upper limit to 0 MW to manage post contingent voltage oscillation", 597.7),
], fuel_category="Wind")
ARWF1 = doc("ARWF1", "Ararat Wind Farm", 241.6, [
    ("F_I+GFT_TG_R60", "Out = Nil, Raise 60 sec requirement for a Network Event - loss of Waubra, Ararat, Crowlands, Bulgana and Murra Warra wind farms due to operation of GFT", 1477.5),
    ("V_NWVIC_GFT1_750", "Limit total output of Ararat, Crowlands, Bulgana, Murra Warra 1 & 2 and Waubra wind farms to 750 MW", 366.5),
], fuel_category="Wind")
WRSF1 = doc("WRSF1", "White Rock Solar Farm", 20.0, [
    ("N_WRWSF_055", "White Rock wind farm and White Rock solar farm upper limit of 55 MW", 85.3),
], fuel_category="Solar")
CLARESF1 = doc("CLARESF1", "Clare Solar Farm", 100.0, [
    ("Q:NIL_CS", "Out = Nil, CQ-SQ transient stability limit (upper limit of 2100MW)", 70.0),
], fuel_category="Solar")
GANNSF1 = doc("GANNSF1", "Gannawarra Solar Farm", 55.0, [
    ("I_6F_NS_150", "Discretionary limit of 150 MW on Buronga to Bundey (6F) 330 kV Line (NSW to SA)", 332.1),
    ("V_GANWRSF_FLT_30", "Limit Gannawarra solar farm upper limit to 30 MW to manage post contingent voltage oscillation", 444.0),
    ("V_GANWRSF_ISL_0", "Gannawarra Solar Farm upper limit of 0 MW to manage risk of islanding on the next contingency", 273.7),
], fuel_category="Solar")
LANCSF1 = doc("LANCSF1", "Lancaster Solar Farm", 94.0, [
    ("C_V_LANCSF1_ZERO", "Commissioning constraint for Lancaster Solar Farm of zero MW", 445.9),
    ("V::N_NIL_V2", "Out = NIL, prevent transient instability for fault and trip of a HWTS-SMTS 500 kV line, VIC accelerates. Yallourn W G1 on 500kV.", 261.3),
    ("C_V_LANCSF1_040", "Commissioning / hold point constraint for Lancaster Solar Farm of 40 MW - HP2", 12.8),
], fuel_category="Solar")
GPWFWST1 = doc("GPWFWST1", "Golden Plains Wind Farm West", 266.0, [
    ("C_V_GPWFWST_012", "Commissioning / hold point constraint for Golden Plains Wind Farm West of 12 MW - HP0B", 28.7),
], fuel_category="Wind")

# Caps the first fix missed, with the published wording: (doc, constraint index, MW, %).
WORDED_CAPS = {
    "CATHROCK": (doc("CATHROCK", "Cathedral Rocks", 66.0, [("S_ISLE_CRK_60", "Discretionary upper limit on Cathedral Rocks windfarm <=60 MW when 4 syn cons I/S  for SA is at risk of islanding - otherwise limited to 10 MW", 107.6)], fuel_category="Wind"), 60, None),
    "EMERASF1": (doc("EMERASF1", "Emerald Solar Park", 88.0, [("Q>NIL_EMBW_EMLV_DS", "Out= Nil, limit Emerald SF to 40MW to avoid overload on Emerald - Lilyvale  66kV line on trip of  Emerald - Comet - Blackwater 66kV line (6056 or 6011)", 139.5)], fuel_category="Solar"), 40, None),
    "MUSSELR1": (doc("MUSSELR1", "Musselroe Wind Farm", 168.0, [("T_MRWF_QLIM_4", "Out = NIL, limit Musselroe Wind Farm to 45 MW if 1 Syncon online only. Swamped if 0 or 2 syncons online", 41.6)], fuel_category="Wind"), 45, None),
    "TUNGATIN": (doc("TUNGATIN", "Tungatinah Power Station", 125.0, [("T_T_TU_0", "Discretionary 0 MW upper limit on Tungatinah", 22.6)], fuel_category="Hydro"), 0, None),
    "LEM_WIL": (doc("LEM_WIL", "Lemonthyme / Wilmot Power Station", 81.6, [("T_LTSH", "Out = Lemonthyme - Sheffield 220 kV line, limit Wilmot generation to 33 MW", 78.8)], fuel_category="Hydro"), 33, None),
    "ALDGASF1": (doc("ALDGASF1", "Aldoga Solar Farm ", 535.2, [("Q_STR_ALDSF_ZERO", "Limit Aldoga Solar farm to zero MW for system strength requirement", 69.6)], fuel_category="Solar"), 0, None),
    "KEPWF1": (doc("KEPWF1", "Kennedy Energy Park", 43.0, [("Q_STR_7C0K_KEP_3", "Limit Kennedy Energy park to 70% if Stan>=2+Stan+Cal>=3+Glad>=2+ (Stan+Cal+Glad) >=7,Kar >=2", 93.4)], fuel_category="Wind"), None, 70),
}


def classes(d):
    return run(FUNCS, f"(() => {{ const d = {json.dumps(d)}; return d.constraints.top_constraints.map(c => constraintClass(d, c)); }})()", PRELUDE)


def caps(d):
    return run(FUNCS, f"(() => {{ const d = {json.dumps(d)}; return d.constraints.top_constraints.map(c => constraintUnitCap(d, c)); }})()", PRELUDE)


def summary(d):
    return run(FUNCS, f"constraintSummaryHTML({json.dumps(d)}, 'Oct 2026')", PRELUDE)


def test_station_named_unit_cap_is_own_unit_and_reaches_the_summary():
    assert classes(YATSF1) == ["System", "Own unit"]
    s = summary(YATSF1)
    assert "held output to 25 MW (735.3h bound) vs 94 MW nameplate" in s
    assert "network context" not in s


def test_hold_point_whose_id_uses_another_abbreviation_is_own_unit():
    assert classes(BRNDBES1) == ["Own unit"]
    s = summary(BRNDBES1)
    assert "±205 MW (0.8h bound) vs 215 MW nameplate" in s
    assert "network context" not in s


def test_zero_mw_cap_counts_only_its_own_hours():
    assert classes(CROWLWF1) == ["System", "Own unit"]
    assert "held output to 0 MW (597.7h bound) vs 80" in summary(CROWLWF1)


@pytest.mark.parametrize("duid", sorted(WORDED_CAPS))
def test_caps_worded_other_ways_are_own_unit_with_their_level(duid):
    d, mw, pct = WORDED_CAPS[duid]
    assert classes(d) == ["Own unit"]
    cap = caps(d)[0]
    assert (cap["mw"], cap["pct"], cap["shared"]) == (mw, pct, False)


def test_every_cap_level_keeps_its_own_hours_zero_included():
    # GANNSF1 was capped at 30 MW for 444 h and at 0 MW for 273.7 h; only one level was shown.
    assert classes(GANNSF1) == ["System", "Own unit", "Own unit"]
    assert "held output to 30 MW (444.0h bound), 0 MW (273.7h bound) vs 55 MW nameplate" in summary(GANNSF1)
    # LANCSF1's zero hold point (445.9 h) was dropped when a 40 MW one was present.
    assert "held output to ±40 MW (12.8h bound), ±0 MW (445.9h bound) vs 94 MW nameplate" in summary(LANCSF1)


def test_a_group_cap_and_a_mention_in_a_list_are_not_own_unit():
    # Ararat is named in both descriptions, but neither caps Ararat alone.
    assert classes(ARWF1) == ["System", "System"]
    s = summary(ARWF1)
    assert s.startswith("<b>Most binding system constraint (through Oct 2026):</b>")
    # The page claims only what its matcher knows, not that nothing caps the unit.
    assert "rather than a unit-specific limit" not in s
    assert "No constraint in this list caps" not in s
    assert "matched no constraint here to this unit" in s


def test_shared_cap_is_own_but_not_compared_with_one_units_nameplate():
    assert classes(WRSF1) == ["Own unit"]
    assert caps(WRSF1)[0]["shared"] is True
    s = summary(WRSF1)
    assert s.startswith("<b>Own-unit constraints")
    assert "nameplate" not in s


def test_a_farm_cap_shared_by_units_in_the_fleet_is_not_compared_with_one_unit():
    # C_V_GPWFWST_012 holds GPWFWST1 and GPWFWST2 together to 12 MW: the fleet has two units
    # at this station, so 12 MW is not one unit's cap against its 266 MW.
    assert classes(GPWFWST1) == ["Own unit"]
    assert caps(GPWFWST1)[0]["shared"] is True
    assert "nameplate" not in summary(GPWFWST1)
    dund = doc("DUNDWF2", "Dundonnell Wind Farm", 46.0, [("V_DUNDWF1_2_3_168", "Discretionary upper limit on Dundonnell WF (1 + 2 + 3) generation of 168 MW", 165.6)], fuel_category="Wind")
    assert classes(dund) == ["Own unit"]
    assert caps(dund)[0] == {"mw": 168, "pct": None, "shared": True}


def test_a_regional_limit_quoting_upper_limit_is_system():
    assert classes(CLARESF1) == ["System"]


def test_a_portfolio_name_never_matches_a_description():
    p = doc(None, "Yatpool", 94.0, [("V_YATPSF_FLT_25", "Limit Yatpool solar farm upper limit to 25 MW", 1.0)],
            type="portfolio", duids=[])
    assert classes(p) == ["System"]


# --- Every published limit that names the unit's station ----------------------------------
# A frozen copy of the published constraint rows with a limit word (tests/fixtures), read by a
# detector written apart from the page's matcher: a clause with a limit word and this station's
# name, that names no line, flow or stability limit and no other station in the fleet. Each
# such row must be classed own unit, unless listed here with the reason.
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "constraint_limits_2026_12.json"
NOT_A_LIMIT_ON_OUTPUT = {
    # A reactive-power test that names the farm; it limits no output level.
    "Q-CKWF_MVAR",
}
SKIP_WORDS = set("mount mt lake port north south east west upper lower new old the cape point saint st water".split())
NETWORK = re.compile(r"\b(line|lines|flow|kv|stability|transfer|frequency|interconnector|loss of|trip of|feeder|feeders)\b", re.I)


def _stem(name):
    for w in re.findall(r"[A-Za-z][A-Za-z-]*", name or ""):
        if len(w) >= 3 and w.lower() not in SKIP_WORDS:
            return w
    return ""


def _names_its_station(unit, fleet_stems, description):
    stems = [s for s in (_stem(p) for p in (unit["station_name"] or "").split("/")) if s]
    own_words = {w.lower() for w in re.findall(r"[A-Za-z][A-Za-z-]*", unit["station_name"] or "")}
    for clause in re.split(r";|\.\s+", description):
        if not re.search(r"\blimit|hold point|commissioning", clause, re.I):
            continue
        if not any(re.search(r"\b" + s + r"\b", clause, re.I) for s in stems):
            continue
        if NETWORK.search(clause):
            continue
        if any(re.search(r"\b" + re.escape(s) + r"\b", clause, re.I) for s in fleet_stems - own_words):
            continue
        return True
    return False


def test_every_published_limit_naming_its_station_is_own_unit():
    if not shutil.which("node"):
        pytest.skip("node not installed")
    data = json.loads(FIXTURE.read_text())
    src = "\n".join(function_source(f) for f in FUNCS)
    script = (f"const esc = s => String(s); const generators = {json.dumps(data['fleet'])};\n{src}\n"
              f"const units = {json.dumps(data['units'])};\n"
              "process.stdout.write(JSON.stringify(units.map(u => u.rows.map(([id, description, total_hours]) =>"
              " constraintClass(u, {id, description, total_hours})))));")
    out = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stderr
    classes_by_unit = json.loads(out.stdout)
    fleet_stems = {_stem(g["station_name"]).lower() for g in data["fleet"]} - {""}
    missed, checked = [], 0
    for unit, cls in zip(data["units"], classes_by_unit):
        for (cid, description, _), c in zip(unit["rows"], cls):
            if not _names_its_station(unit, fleet_stems, description):
                continue
            checked += 1
            if c != "Own unit" and cid not in NOT_A_LIMIT_ON_OUTPUT:
                missed.append(f"{unit['duid']} {cid}: {description[:120]}")
    assert checked > 50  # 96 rows in the Dec 2026 copy
    assert not missed, "limits naming the station not classed own unit:\n" + "\n".join(missed)
