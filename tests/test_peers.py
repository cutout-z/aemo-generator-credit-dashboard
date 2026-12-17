"""Peer percentiles and the change on last year for the KPI row (finding credit-20261217-50).

The KPI row gave a unit's figures with nothing to read them against, and the
capacity factor chart drew a fixed 25% line for every fuel, a line a battery
(NSW median 5.2%) or a wind farm (VIC median 27.8%) never relates to. src/peers.py
now ranks each unit among units of the same fuel in its region (NEM-wide below
5 others) over one 12-month window, counting only units with all 12 months; the
page shows the rank, the change on the same months a year earlier, and the
peers' median as the chart's line, and shows none of it while peers.json is
unpublished.

The review of that change (credit-20261217-50 review): "Fossil" put coal units
among gas peakers (LYA2, 2nd lowest of 10 VIC coal units, read 73rd
percentile), so groups are now AEMO Gen Info technology (split by detail);
commissioning units were ranked and pulled their peers down (GOESF1, GESF1)
and read as growth (GPWFEST3 +253%, BDL01 +815% on a 0.2% base); the
generation rank only measured size; peers_file trusted a file's existence; a
failed fetch was remembered for the session and held the charts back.
"""

import logging

import json

import pandas as pd
import pytest

from src.peers import MIN_PEERS, RAMP_MONTHS, RULE_VERSION, build_peers, capacity_ratio, peer_group, published_check, write_peers
from tests.page_js import PAGE, run

MONTHS = [f"2025-{m:02d}" for m in range(1, 13)] + [f"2026-{m:02d}" for m in range(1, 13)]


def _doc(duid, region="VIC1", fuel="Solar", cf=0.2, cap=100.0, months=MONTHS, mlf=("FY26-27", 0.95), **extra):
    n = len(months)
    gen = [cf * cap * 730] * n
    doc = {
        "duid": duid, "region": region, "fuel_category": fuel, "capacity_mw": cap, "market": "NEM",
        "monthly": {"months": list(months), "generation_mwh": gen, "capacity_factor": [cf] * n,
                    "revenue_aud": [g * 50 for g in gen], "revenue_loss_adjusted_aud": [g * 49 for g in gen]},
        "mlf": {"years": ["FY25-26", mlf[0]], "values": [0.9, mlf[1]]},
    }
    doc.update(extra)
    return doc


def _fleet(n, region="VIC1", fuel="Solar", start=0.10, step=0.01, tech=None, detail=None, prefix=None, **extra):
    docs = [_doc(f"{prefix or region + '_' + fuel}_{i}", region, fuel, cf=round(start + step * i, 3), **extra)
            for i in range(n)]
    if tech:
        for d in docs:
            d["gen_info"] = _gen_info(tech, detail)
    return docs


def _gen_info(tech, detail=None, status="In Service", cap=100.0):
    return {"units": [{"technology": tech, "technology_detail": detail, "commitment_status": status,
                       "capacity_mw": cap}]}


def test_unit_is_ranked_among_its_region_and_fuel():
    docs = _fleet(8) + _fleet(8, fuel="Wind", start=0.3)
    p = build_peers(docs)
    assert p["window"] == {"start": "2026-01", "end": "2026-12", "months": 12}
    u = p["units"]["VIC1_Solar_7"]           # highest CF of 8 solar units
    assert (u["scope"], u["fuel"], u["group"], u["n"]) == ("VIC1", "Solar", "solar", 7)
    assert u["pct"]["capacity_factor"] == 100
    assert u["median_cf"] == 0.13            # median of the other seven (0.10 to 0.16)
    assert p["units"]["VIC1_Solar_0"]["pct"]["capacity_factor"] == 0
    assert p["units"]["VIC1_Solar_3"]["pct"]["capacity_factor"] == 43   # 3 of 7 below


def test_ties_count_half():
    docs = [_doc(f"U{i}", cf=0.2) for i in range(6)]
    assert build_peers(docs)["units"]["U0"]["pct"]["capacity_factor"] == 50


def test_a_region_with_fewer_than_five_others_falls_back_to_the_nem():
    docs = _fleet(3, region="TAS1") + _fleet(6, region="VIC1")
    u = build_peers(docs)["units"]["TAS1_Solar_0"]
    assert u["scope"] == "NEM" and u["n"] == 8
    assert build_peers(docs)["units"]["VIC1_Solar_0"]["scope"] == "VIC1"
    assert MIN_PEERS == 5


def test_too_few_peers_anywhere_means_no_rank():
    assert build_peers(_fleet(5))["units"] == {}     # four others each


def test_partial_history_is_left_out_and_is_nobody_s_peer():
    docs = _fleet(6)
    docs.append(_doc("NEW", cf=0.9, months=MONTHS[15:]))          # first month 2026-04: 9 of 12
    gap = _doc("GAP", cf=0.9)
    gap["monthly"]["capacity_factor"][20] = None                  # 2026-09 missing
    docs.append(gap)
    p = build_peers(docs)
    assert "NEW" not in p["units"] and "GAP" not in p["units"]
    assert p["units_counted"] == 6
    assert all(u["n"] == 5 for u in p["units"].values())          # neither is anyone's peer


def test_the_window_is_the_month_most_files_end_at():
    docs = _fleet(7)
    docs.append(_doc("LAGGING", months=MONTHS[:-2]))              # ends 2026-10, two months behind
    p = build_peers(docs)
    assert p["window"]["end"] == "2026-12"
    assert "LAGGING" not in p["units"]


def test_mlf_is_compared_only_with_the_same_year():
    docs = _fleet(7)
    docs.append(_doc("OLD_MLF", mlf=("FY25-26", 0.99)))
    p = build_peers(docs)
    assert p["mlf_fy"] == "FY26-27"
    assert "mlf" not in p["units"]["OLD_MLF"]["pct"]
    assert p["units"]["VIC1_Solar_0"]["n_mlf"] == 6               # the other six FY26-27 finals


def test_stations_are_not_ranked_or_peers():
    docs = _fleet(6) + [_doc("station_X", type="station", cf=0.9)]
    p = build_peers(docs)
    assert "station_X" not in p["units"] and p["units"]["VIC1_Solar_0"]["n"] == 5


def test_coal_is_ranked_among_coal_not_among_gas_peakers():
    # VIC1 as published: 10 coal units at 50% to 77% CF, 8 open-cycle gas units at about 1%.
    coal = _fleet(10, fuel="Fossil", start=0.50, step=0.03, tech="Coal", prefix="COAL")
    gas = _fleet(8, fuel="Fossil", start=0.005, step=0.001, tech="Gas Turbine", detail="OCGT", prefix="OCGT")
    p = build_peers(coal + gas)["units"]
    lya2 = p["COAL_1"]                                            # 2nd lowest coal unit
    assert (lya2["group"], lya2["n"]) == ("coal", 9)
    assert lya2["pct"]["capacity_factor"] == 11                   # 1 of 9 below, not 9 of 17
    assert lya2["median_cf"] == 0.65                              # the coal median, not 0.3%
    assert p["OCGT_0"]["group"] == "open-cycle gas" and p["OCGT_0"]["n"] == 7


def test_gas_and_hydro_split_by_gen_info_detail():
    ocgt = _fleet(6, fuel="Fossil", start=0.02, tech="Gas Turbine", detail="OCGT", prefix="OC")
    ccgt = _fleet(6, fuel="Fossil", start=0.40, tech="Gas Turbine", detail="CCGT", prefix="CC")
    dam = _fleet(6, region="TAS1", fuel="Hydro", start=0.40, tech="Hydro", detail="Dam", prefix="DAM")
    pumped = _fleet(6, region="TAS1", fuel="Hydro", start=0.10, tech="Hydro", detail="Pumped Hydro", prefix="PH")
    p = build_peers(ocgt + ccgt + dam + pumped)["units"]
    assert {(p[k]["group"], p[k]["n"]) for k in ("OC_0", "CC_0", "DAM_0", "PH_0")} == {
        ("open-cycle gas", 5), ("combined-cycle gas", 5), ("dam hydro", 5), ("pumped hydro", 5)}
    assert p["CC_0"]["median_cf"] == 0.43 and p["OC_0"]["median_cf"] == 0.05


@pytest.mark.parametrize("fuel, gen_info, group", [
    ("Fossil", _gen_info("Coal", "Brown Coal"), "coal"),
    ("Fossil", _gen_info("Gas Turbine"), None),                  # gas before the detail is published
    ("Hydro", _gen_info("Hydro"), None),                          # hydro likewise
    ("Fossil", _gen_info("Gas Turbine", "Other"), None),          # Gen Info's own "Other"
    ("Fossil", _gen_info("Other", "Other"), None),                # waste coal mine gas
    ("Other Renewable", _gen_info("Gas Turbine", "OCGT"), None),  # landfill gas listed as a gas turbine
    ("Fossil", None, None),                                       # no Gen Info: Fossil names no one plant type
    ("Hydro", None, None),
    ("Other Renewable", None, None),
    ("Solar", None, "solar"),                                     # these fuels name one
    ("Battery", None, "battery"),
    ("Solar", _gen_info("Wind"), None),                           # Gen Info and the Registration List disagree
])
def test_peer_group_needs_a_known_kind_of_plant(fuel, gen_info, group):
    doc = _doc("X", fuel=fuel)
    if gen_info:
        doc["gen_info"] = gen_info
    assert peer_group(doc) == group


def test_unit_files_carry_gen_info_technology_detail():
    # The split of gas and hydro needs Gen Info's Technology Detail on each unit file.
    from src.geninfo import attach_geninfo_doc

    doc = {}
    rows = pd.DataFrame([{"duid": "BDL01", "unit_id": "100501", "technology": "Gas Turbine",
                          "technology_detail": "OCGT", "commitment_status": "In Service", "capacity_mw": 47.0}])
    attach_geninfo_doc(doc, rows)
    assert doc["gen_info"]["units"][0]["technology_detail"] == "OCGT"
    doc["fuel_category"] = "Fossil"
    assert peer_group(doc) == "open-cycle gas"


def test_two_technologies_on_one_duid_have_no_group():
    # CCGT with Steam Turbine is one combined cycle (test below); other mixes are no one kind of plant.
    doc = _doc("X", fuel="Fossil")
    doc["gen_info"] = {"units": _gen_info("Gas Turbine", "OCGT")["units"] + _gen_info("Gas Turbine", "CCGT")["units"]}
    assert peer_group(doc) is None
    doc["gen_info"] = {"units": _gen_info("Coal")["units"] + _gen_info("Gas Turbine", "Steam Turbine")["units"]}
    assert peer_group(doc) is None


def test_a_unit_of_unknown_type_is_not_ranked_and_is_nobody_s_peer():
    docs = _fleet(6, fuel="Fossil", tech="Coal")
    docs.append(_doc("GT", fuel="Fossil", cf=0.01, gen_info=_gen_info("Gas Turbine")))
    p = build_peers(docs)
    assert "GT" not in p["units"] and p["units"]["VIC1_Fossil_0"]["n"] == 5
    assert p["left_out"] == {"unknown_type": 1}


def test_commissioning_units_are_not_ranked_and_are_nobody_s_peer():
    docs = _fleet(6)
    # All 12 window months published, but first output 6 months before the window (GPWFEST3-like).
    late = _doc("LATE", cf=0.02, months=MONTHS)
    late["monthly"]["generation_mwh"][:6] = [0.0] * 6
    # A year of output before the window, but Gen Info still lists it In Commissioning (MCINTYR1).
    docs += [late, _doc("COMM", cf=0.02, gen_info=_gen_info("Solar PV", "Single Axis Tracking", "In Commissioning"))]
    # Output from exactly RAMP_MONTHS before the window: settled.
    docs.append(_doc("EDGE", cf=0.5, gen_info=_gen_info("Solar PV", status="Announced Withdrawal")))
    p = build_peers(docs)
    assert RAMP_MONTHS == 12
    assert "LATE" not in p["units"] and "COMM" not in p["units"]
    assert p["units"]["EDGE"]["n"] == 6
    u = p["units"]["VIC1_Solar_0"]                               # peers 0.11 to 0.15 and EDGE's 0.5:
    assert (u["n"], u["median_cf"]) == (6, 0.135)                 # the ramping units' 2% pulls nothing down
    assert p["left_out"] == {"ramp_up": 2}


def test_generation_is_not_ranked():
    # Within a group, total generation ranked size: a big unit was "Highest" at any capacity factor.
    p = build_peers(_fleet(8))
    assert all(set(u["pct"]) == {"revenue_per_mw", "capacity_factor", "mlf"} for u in p["units"].values())


def test_capacity_ratio_is_published_only_on_a_20_percent_gap():
    docs = _fleet(6, tech="Solar PV")
    docs[0]["gen_info"]["units"][0]["capacity_mw"] = 50.0         # registered 100 MW: 2.00x
    docs[1]["gen_info"]["units"][0]["capacity_mw"] = 84.0         # 1.19x: under the gap
    docs[2]["gen_info"]["units"][0]["capacity_mw"] = 125.0        # 0.80x: Gen Info larger
    u = build_peers(docs)["units"]
    assert u[docs[0]["duid"]]["capacity_ratio"] == 2.0
    assert "capacity_ratio" not in u[docs[1]["duid"]]
    assert u[docs[2]["duid"]]["capacity_ratio"] == 0.8


def test_write_peers_logs_unreadable_unit_files(tmp_path, caplog):
    gen = tmp_path / "generators"
    gen.mkdir()
    for d in _fleet(6, tech="Solar PV"):
        (gen / f"{d['duid']}.json").write_text(json.dumps(d))
    (gen / "BROKEN.json").write_text("{not json")
    with caplog.at_level(logging.WARNING, logger="src.peers"):
        assert write_peers(gen, tmp_path) == tmp_path / "peers.json"
    assert any("BROKEN.json" in r.getMessage() for r in caplog.records)


def test_generate_all_writes_peers_json(tmp_path):
    from src.generate_json import generate_all

    duids = [f"S{i}" for i in range(6)]
    generators = pd.DataFrame({
        "DUID": duids, "STATION_NAME": [f"Solar {i}" for i in range(6)], "REGION": ["QLD1"] * 6,
        "FUEL_CATEGORY": ["Solar"] * 6, "CAPACITY_MW": [100.0] * 6,
        "TECHNOLOGY": ["Solar"] * 6, "CONNECTION_POINT": [f"CP{i}" for i in range(6)],
    })
    rows = [(d, m, 1000.0 * (i + 1), 0.01 * (i + 1)) for i, d in enumerate(duids) for m in MONTHS]
    monthly = pd.DataFrame(rows, columns=["duid", "month", "generation_mwh", "capacity_factor"])
    monthly["revenue_aud"] = monthly["generation_mwh"] * 50.0
    out = tmp_path / "generators"
    gen_info = _gen_info_rows(duids)
    report = {}
    generate_all(generators, monthly_aggregates=monthly, output_dir=str(out), report=report, gen_info=gen_info)
    assert report == {"peers_file": True}
    p = json.loads((tmp_path / "peers.json").read_text())
    assert p["units"]["S5"]["pct"]["capacity_factor"] == 100
    assert p["units"]["S0"]["scope"] == "QLD1" and p["units"]["S0"]["n"] == 5

    # A metadata-only run writes unit files without monthly data: it leaves peers.json alone.
    before = (tmp_path / "peers.json").read_text()
    generate_all(generators, output_dir=str(out))
    assert (tmp_path / "peers.json").read_text() == before

    # A run that ranks nobody leaves the old file, and reports that this run's ranks are not in it.
    report = {}
    generate_all(generators, monthly_aggregates=monthly[monthly["month"] == MONTHS[-1]],
                 output_dir=str(out), report=report, gen_info=gen_info)
    assert (tmp_path / "peers.json").read_text() == before
    assert report == {"peers_file": False}


def test_write_peers_without_rankable_units_writes_nothing(tmp_path):
    gen = tmp_path / "generators"
    gen.mkdir()
    (gen / "A.json").write_text(json.dumps(_doc("A", gen_info=_gen_info("Solar PV"))))
    assert write_peers(gen, tmp_path) is None
    assert not (tmp_path / "peers.json").exists()


def _gen_info_rows(duids, tech="Solar PV", detail=None, status="In Service"):
    return pd.DataFrame([{"duid": d, "unit_id": f"9{i}", "technology": tech, "technology_detail": detail,
                          "commitment_status": status, "capacity_mw": 100.0} for i, d in enumerate(duids)])


def test_no_gen_info_no_peers_file(tmp_path, caplog):
    # Without the register coal, gas and hydro have no group and commissioning units read as settled.
    gen = tmp_path / "generators"
    gen.mkdir()
    for d in _fleet(6) + _fleet(6, fuel="Fossil", prefix="COAL"):
        (gen / f"{d['duid']}.json").write_text(json.dumps(d))
    with caplog.at_level(logging.WARNING, logger="src.peers"):
        assert write_peers(gen, tmp_path) is None
    assert not (tmp_path / "peers.json").exists()
    assert "No unit file carries Gen Info" in caplog.text
    for d in _fleet(6, tech="Solar PV"):                           # the same fleet with the register
        (gen / f"{d['duid']}.json").write_text(json.dumps(d))
    assert write_peers(gen, tmp_path) is not None


# CPSA (Osborne) as AEMO's Generation Information register lists it: two gas turbines and the steam
# turbine of one combined cycle, three Gen Info units on one DUID.
CPSA_ROWS = [
    {"duid": "CPSA", "unit_id": "105401", "technology": "Gas Turbine", "technology_detail": "CCGT",
     "commitment_status": "In Service", "capacity_mw": 43.7},
    {"duid": "CPSA", "unit_id": "105402", "technology": "Gas Turbine", "technology_detail": "CCGT",
     "commitment_status": "In Service", "capacity_mw": 43.7},
    {"duid": "CPSA", "unit_id": "105403", "technology": "Gas Turbine", "technology_detail": "Steam Turbine",
     "commitment_status": "In Service", "capacity_mw": 57.0},
]


def test_a_combined_cycle_listed_as_gas_and_steam_turbines_is_combined_cycle_gas():
    from src.geninfo import attach_geninfo_doc

    cpsa = _doc("CPSA", region="SA1", fuel="Fossil", cf=0.12, cap=180.0)
    attach_geninfo_doc(cpsa, pd.DataFrame(CPSA_ROWS))
    assert peer_group(cpsa) == "combined-cycle gas"
    ccgt = _fleet(8, region="SA1", fuel="Fossil", start=0.10, tech="Gas Turbine", detail="CCGT", prefix="CC")
    p = build_peers(ccgt + [cpsa])
    assert (p["units"]["CPSA"]["group"], p["units"]["CPSA"]["n"]) == ("combined-cycle gas", 8)
    # Any other mix is still no one kind of plant.
    mixed = _doc("X", fuel="Fossil", gen_info={"units": _gen_info("Gas Turbine", "OCGT")["units"]
                                                + _gen_info("Gas Turbine", "Steam Turbine")["units"]})
    assert peer_group(mixed) is None


def test_a_group_too_small_to_rank_anyone_is_named():
    # Gas steam turbine as published: 5 units NEM-wide, so each has 4 others and none is ranked.
    steam = _fleet(5, region="SA1", fuel="Fossil", start=0.05, tech="Gas Turbine", detail="Steam Turbine", prefix="ST")
    ccgt = _fleet(6, region="SA1", fuel="Fossil", start=0.30, tech="Gas Turbine", detail="CCGT", prefix="CC")
    p = build_peers(steam + ccgt)
    assert not any(k.startswith("ST") for k in p["units"]) and p["left_out"] == {"too_few_peers": 5}
    assert p["groups_unranked"] == {"gas steam turbine": 5}
    assert "Gas steam turbine counts 5 units NEM-wide, fewer than 5 others each, so none is ranked." in p["basis"]
    assert p["rule_version"] == RULE_VERSION


def test_published_file_is_compared_only_with_the_same_rules():
    # A rule change cannot rebuild the published file before the lane runs it.
    assert published_check({"rule_version": RULE_VERSION}, {"peers_rule_version": RULE_VERSION}) == "compare"
    assert published_check({"rule_version": RULE_VERSION}, {}) == "compare"
    assert published_check({}, {"peers_rule_version": 1}) == "earlier_rules"        # file before the stamp
    assert published_check({"rule_version": RULE_VERSION - 1}, None) == "earlier_rules"
    # After a run of these rules the file must be theirs.
    assert published_check({"rule_version": RULE_VERSION - 1}, {"peers_rule_version": RULE_VERSION}) == "stale"


def test_station_files_record_each_member_s_first_output_and_status(tmp_path):
    from src.generate_json import generate_all

    duids = ["TALWA1", "TALWB1"]                                   # Tallawarra A, and B added later
    generators = pd.DataFrame({
        "DUID": duids, "STATION_NAME": ["Tallawarra"] * 2, "REGION": ["NSW1"] * 2,
        "FUEL_CATEGORY": ["Fossil"] * 2, "CAPACITY_MW": [440.0, 320.0],
        "TECHNOLOGY": ["CCGT", "OCGT"], "CONNECTION_POINT": ["CP1", "CP2"],
    })
    rows = [(d, m, 0.0 if d == "TALWB1" and m < "2025-07" else 1000.0, 0.1) for d in duids for m in MONTHS]
    monthly = pd.DataFrame(rows, columns=["duid", "month", "generation_mwh", "capacity_factor"])
    monthly["revenue_aud"] = monthly["generation_mwh"] * 50.0
    out = tmp_path / "generators"
    gi = _gen_info_rows(duids, tech="Gas Turbine")
    gi.loc[gi["duid"] == "TALWB1", "commitment_status"] = "In Commissioning"
    generate_all(generators, monthly_aggregates=monthly, output_dir=str(out), gen_info=gi)
    station = json.loads((out / "station_Tallawarra.json").read_text())
    assert station["members"] == [
        {"duid": "TALWA1", "first_output_month": "2025-01", "gen_info_statuses": ["In Service"]},
        {"duid": "TALWB1", "first_output_month": "2025-07", "gen_info_statuses": ["In Commissioning"]},
    ]
    generate_all(generators, monthly_aggregates=monthly, output_dir=str(out))        # a run without Gen Info
    station = json.loads((out / "station_Tallawarra.json").read_text())
    assert [m["gen_info_statuses"] for m in station["members"]] == [None, None]


# ---- the page ---------------------------------------------------------------------------------

FUNCS = ["fmtMonthLong", "peerFor", "ordinal", "peerGroupName", "unrankedGroupsNote", "peerRankText",
         "genInfoCommissioning", "stationMemberRamping", "monthShift", "yoyContext", "signed", "kpiContextHTML"]
PRELUDE = ("const esc = v => String(v == null ? '' : v); const KPI_WINDOW = 12; "
           "const MONTH_ABBR = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];")
PEERS = {"window": {"start": "2026-01", "end": "2026-12", "months": 12}, "mlf_fy": "FY26-27", "min_peers": 5,
         "units": {"U1": {"fuel": "Solar", "group": "solar", "scope": "VIC1", "n": 17, "median_cf": 0.1582,
                          "pct": {"revenue_per_mw": 0, "capacity_factor": 41, "mlf": 15}, "n_mlf": 17},
                   "U2": {"fuel": "Battery", "group": "battery", "scope": "NEM", "n": 30, "median_cf": 0.05,
                          "pct": {"revenue_per_mw": 52, "capacity_factor": 61}},
                   "LYA2": {"fuel": "Fossil", "group": "coal", "scope": "VIC1", "n": 9, "median_cf": 0.65,
                            "pct": {"revenue_per_mw": 22, "capacity_factor": 11}},
                   "BIG": {"fuel": "Battery", "group": "battery", "scope": "NSW1", "n": 7, "median_cf": 0.05,
                           "capacity_ratio": 2.82, "pct": {"revenue_per_mw": 0, "capacity_factor": 0}}}}


def _ctx(doc, peers=PEERS):
    return run(FUNCS, f"kpiContextHTML({json.dumps(doc)}, {json.dumps(peers)})", PRELUDE)


# Three years: the earlier compared year (2025) needs a year of output before it.
PAGE_MONTHS = [f"2024-{m:02d}" for m in range(1, 13)] + MONTHS


def _page_doc(duid="U1", **kw):
    d = _doc(duid, months=PAGE_MONTHS, **kw)
    d["monthly"]["generation_mwh"] = [100.0] * 24 + [110.0] * 12
    d["monthly"]["capacity_factor"] = [0.20] * 24 + [0.22] * 12
    return d


def test_ranks_and_basis_under_each_kpi():
    c = _ctx(_page_doc())
    assert "data-peer" not in c["kpiGen"]                          # generation is not ranked
    assert "Per MW: Lowest · 17 VIC1 solar peers" in c["kpiRev"]
    assert "41st percentile · 17 VIC1 solar peers" in c["kpiCF"] and "15th percentile · 17 VIC1" in c["kpiMLF"]
    assert "Jan 2026 – Dec 2026" in c["foot"] and "among VIC1 solar units" in c["foot"]
    assert "per registered MW" in c["foot"] and "Generation is not ranked" in c["foot"]


def test_the_page_names_the_real_group():
    c = _ctx(_page_doc("LYA2", fuel="Fossil"))
    assert "11th percentile · 9 VIC1 coal peers" in c["kpiCF"]
    assert "among VIC1 coal units" in c["foot"] and "fossil" not in c["foot"].lower()


def test_nem_fallback_is_named():
    c = _ctx(_page_doc("U2", fuel="Battery"))
    assert "61st percentile · 30 NEM-wide battery peers" in c["kpiCF"]
    assert "among the NEM’s battery units (its region has fewer than 5 others)" in c["foot"]
    assert "data-peer" not in c["kpiMLF"]                          # no MLF rank published


def test_per_mw_and_cf_ranks_carry_the_capacity_caveat():
    c = _ctx(_page_doc("BIG", fuel="Battery"))
    caveat = "Registered 2.82× Gen Info capacity: ranked on registered MW"
    assert caveat in c["kpiRev"] and caveat in c["kpiCF"]
    assert "data-peer-caveat" not in _ctx(_page_doc())["kpiCF"]


def test_a_corrected_units_caveat_does_not_call_the_correction_registered():
    """HUMEV: the List and Gen Info both say 29 MW; 58 MW is the dashboard's correction."""
    doc = _page_doc("BIG", fuel="Hydro")
    doc["capacity_mw"] = 58
    doc["capacity_override"] = {"source": "CAPACITY_OVERRIDES", "registration_list_mw": 29.0}
    doc["gen_info"] = {"units": [{"capacity_mw": 29.0}]}
    peers = json.loads(json.dumps(PEERS))
    peers["units"]["BIG"].update(fuel="Hydro", group="dam hydro", capacity_ratio=capacity_ratio(doc))
    c = _ctx(doc, peers)
    for kpi in ("kpiRev", "kpiCF"):
        assert "Ranked on the corrected 58 MW, 2.00× Gen Info capacity" in c[kpi]
        assert "Registered 2.00×" not in c[kpi]
    assert "per registered MW (corrected MW for units this dashboard corrects)" in c["foot"]


def test_the_foot_names_the_correction_where_no_caveat_shows():
    """LOYYB1: 580 MW corrected against 600 MW Gen Info has no caveat, and its peers rank against it."""
    doc = _page_doc("LYA2", fuel="Fossil")
    doc["capacity_override"] = {"source": "CAPACITY_OVERRIDES", "registration_list_mw": 500.0}
    c = _ctx(doc)
    assert "data-peer-caveat" not in c["kpiRev"]
    assert "per registered MW (corrected MW for units this dashboard corrects)" in c["foot"]


def test_change_on_the_same_months_last_year():
    c = _ctx(_page_doc())
    assert "+10.0% vs same months last year" in c["kpiGen"]
    assert "+2.0 pts vs same months last year" in c["kpiCF"]
    assert "+0.0500 vs FY25-26" in c["kpiMLF"]


def test_no_peers_file_shows_no_rank_and_no_basis():
    c = _ctx(_page_doc(), None)
    assert all("data-peer" not in c[k] for k in ("kpiGen", "kpiRev", "kpiCF", "kpiMLF"))
    assert c["foot"] == ""
    assert "data-yoy" in c["kpiGen"]                               # the change needs no peers file


def test_a_unit_whose_window_is_not_the_peers_window_is_not_ranked():
    d = _page_doc()
    d["monthly"] = {k: v[:-1] for k, v in d["monthly"].items()}    # ends 2026-11
    c = _ctx(d)
    assert "data-peer" not in c["kpiGen"]
    assert c["foot"].startswith(" No peer percentile for this unit")


def test_a_part_year_is_not_compared():
    d = _page_doc()
    d["monthly"]["generation_mwh"][15] = None                      # a month of last year missing
    y = run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE)
    assert "generation" not in y and y["capacity_factor"] is not None
    d["monthly"] = {k: v[14:] for k, v in d["monthly"].items()}    # 22 months: no full prior year
    assert run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE) is None


def test_no_change_while_either_year_is_commissioning():
    d = _page_doc()
    d["monthly"]["generation_mwh"][:6] = [0.0] * 6                 # first output 2024-07: the earlier
    assert run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE) is None        # year is months 7 to 18
    d["monthly"]["generation_mwh"][:6] = [100.0] * 6               # first output 2024-01: settled
    assert round(run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE)["generation"], 4) == 0.1
    d["monthly"] = {k: v[12:] for k, v in d["monthly"].items()}    # GPWFEST3: output starts in the earlier year
    assert run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE) is None
    comm = _page_doc(gen_info=_gen_info("Wind", status="In Commissioning"))       # MCINTYR1
    assert run(FUNCS, f"yoyContext({json.dumps(comm)})", PRELUDE) is None


def test_no_percent_change_on_a_negligible_base():
    d = _page_doc(fuel="Fossil")
    d["monthly"]["capacity_factor"] = [0.002] * 24 + [0.016] * 12  # BDL01: 0.2% a year earlier
    y = run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE)
    assert "generation" not in y and "revenue" not in y
    assert round(y["capacity_factor"], 4) == 0.014                 # the point change still shows
    d["monthly"]["capacity_factor"] = [0.011] * 24 + [0.016] * 12  # 1.1%: compared
    assert run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE)["generation"] > 0


def test_revenue_change_uses_one_basis_for_both_years():
    d = _page_doc()
    d["monthly"]["revenue_aud"] = [100.0] * 36
    d["monthly"]["revenue_loss_adjusted_aud"] = [None] * 24 + [200.0] * 12   # DLF only this year
    y = run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE)
    assert y["revenue"] == 0                                       # MLF-only both years, not +100%


SETTLED_MEMBERS = [{"duid": "A1", "first_output_month": "2020-01", "gen_info_statuses": ["In Service"]},
                   {"duid": "A2", "first_output_month": "2024-01", "gen_info_statuses": []}]


def test_stations_compare_only_with_the_same_members_and_portfolios_not_at_all():
    st = _page_doc("station_X", type="station", members=SETTLED_MEMBERS)
    st["monthly"]["capacity_basis_mw"] = [100.0] * 36
    assert run(FUNCS, f"yoyContext({json.dumps(st)})", PRELUDE)["generation"] > 0
    st["monthly"]["capacity_basis_mw"][14] = 60.0                  # a member not yet reporting
    assert run(FUNCS, f"yoyContext({json.dumps(st)})", PRELUDE) is None
    pf = _page_doc("x", type="portfolio")
    assert run(FUNCS, f"yoyContext({json.dumps(pf)})", PRELUDE) is None
    assert _ctx(pf)["foot"] == ""                                  # no rank for a portfolio either


@pytest.mark.parametrize("member, why", [
    ({"first_output_month": "2024-07", "gen_info_statuses": ["In Service"]}, "a member's first year overlaps"),
    ({"first_output_month": "2020-01", "gen_info_statuses": ["In Commissioning"]}, "Gen Info: commissioning"),
    ({"first_output_month": "2020-01", "gen_info_statuses": None}, "status unknown (run without Gen Info)"),
    ({"first_output_month": "2020-01"}, "status missing"),
])
def test_no_station_change_while_a_member_is_ramping_or_unknown(member, why):
    # Tallawarra B, a battery added to a wind or solar farm: the station's summed output and constant
    # capacity basis hide the new member, so its own record decides.
    st = _page_doc("station_X", type="station", members=SETTLED_MEMBERS + [dict(member, duid="NEW1")])
    st["monthly"]["capacity_basis_mw"] = [100.0] * 36
    assert run(FUNCS, f"yoyContext({json.dumps(st)})", PRELUDE) is None, why


def test_a_member_with_no_output_on_record_does_not_stop_the_change():
    # It added nothing to either year (Kareeya 5, Eildon 3 as published); once it starts, its first
    # output month is recent and stops the comparison then.
    st = _page_doc("station_X", type="station", members=SETTLED_MEMBERS + [
        {"duid": "IDLE1", "first_output_month": None, "gen_info_statuses": ["In Service"]}])
    st["monthly"]["capacity_basis_mw"] = [100.0] * 36
    assert run(FUNCS, f"yoyContext({json.dumps(st)})", PRELUDE)["generation"] > 0


def test_no_station_change_without_the_members_record():
    # A station file built before members were published cannot show its members are settled.
    st = _page_doc("station_X", type="station")
    st["monthly"]["capacity_basis_mw"] = [100.0] * 36
    assert run(FUNCS, f"yoyContext({json.dumps(st)})", PRELUDE) is None


def test_the_no_rank_reason_names_groups_too_small_to_rank():
    peers = dict(PEERS, groups_unranked={"gas steam turbine": 5, "pumped hydro": 3})
    foot = _ctx(_page_doc("NPS", fuel="Fossil"), peers)["foot"]
    assert foot.startswith(" No peer percentile for this unit")
    assert ("at least 5 other units of it; gas steam turbine (5 units NEM-wide) and pumped hydro "
            "(3 units NEM-wide) have too few to rank any unit.") in foot
    assert _ctx(_page_doc("NPS", fuel="Fossil"))["foot"].endswith("other units of it.")


def test_the_no_rank_reason_appears_when_the_file_arrives():
    # The file can arrive after an unranked unit is drawn: the KPI row is redrawn then too.
    stub = ("let peersData = " + json.dumps(PEERS) + "; const drawn = []; "
            "const renderKPIs = d => drawn.push(d.duid || d.type); "
            "const peerFor = (d, p) => (p.units[d.duid] || null); const peerMedianLine = () => null; "
            "const document = {getElementById: () => null};")
    expr = ("(addPeerContext({duid: 'NPS'}), addPeerContext({duid: 'U1'}), "
            "addPeerContext({type: 'station', station_name: 'X'}), drawn)")
    assert run(["addPeerContext"], expr, stub) == ["NPS", "U1"]


def test_capacity_factor_line_is_the_peer_median_not_25_percent():
    page = PAGE.read_text()
    assert "referenceLine(0.25" not in page
    assert "referenceLine(peer.median_cf, 'Peer median '" in page
    assert "shapes: bench ? [bench.shape] : []" in page


def test_the_unit_is_drawn_without_waiting_for_peers():
    # Ranks are extras: the charts and KPIs are drawn first, the ranks added when the file arrives.
    page = PAGE.read_text()
    assert "await loadPeers()" not in page
    start = page.index("const data = await resp.json();")
    handler = page[start:page.index("document.getElementById('downloadButtons')", start)]
    assert handler.index("renderCharts(data);") < handler.index("loadPeers().then(")
    assert "addPeerContext(data)" in handler


def _load_peers(manifest):
    """Run loadPeers against a stub fetch; return the URLs asked for and what it resolved."""
    stub = ("let peersData = null; let peersReady = null; const asked = []; "
            "const files = {'data/run_status.json': " + json.dumps(manifest) + ", 'data/peers.json': " + json.dumps(PEERS) + "}; "
            "const fetch = url => { asked.push(url); const body = files[url]; "
            "return Promise.resolve({ok: body != null, json: () => Promise.resolve(body)}); };")
    return run(["loadPeers"], "loadPeers().then(d => ({asked, units: d ? Object.keys(d.units) : null}))", stub)


@pytest.mark.parametrize("failure", ["network", "http"])
def test_a_failed_peers_fetch_is_tried_again(failure):
    # One dropped request must not leave the session without ranks.
    stub = ("let peersData = null; let peersReady = null; const asked = []; let calls = 0; "
            "const files = {'data/run_status.json': {outputs: {peers_file: true}}, 'data/peers.json': " + json.dumps(PEERS) + "}; "
            "const fetch = url => { asked.push(url); calls += 1; "
            + ("if (calls === 2) return Promise.reject(new TypeError('Failed to fetch')); " if failure == "network" else
               "if (calls === 2) return Promise.resolve({ok: false, json: () => Promise.resolve(null)}); ") +
            "return Promise.resolve({ok: true, json: () => Promise.resolve(files[url])}); };")
    expr = ("loadPeers().then(a => loadPeers().then(b => loadPeers().then(c => "
            "({first: a, second: b ? Object.keys(b.units).length : null, third: c === b, asked}))))")
    out = run(["loadPeers"], expr, stub)
    assert out["first"] is None and out["second"] == 4 and out["third"] is True
    assert out["asked"] == ["data/run_status.json", "data/peers.json"] * 2       # third call: cached


def test_peers_file_is_fetched_only_once_a_run_says_it_was_written():
    unpublished = _load_peers({"outputs": {"generator_files": 581}})
    assert unpublished == {"asked": ["data/run_status.json"], "units": None}
    published = _load_peers({"outputs": {"generator_files": 581, "peers_file": True}})
    assert published == {"asked": ["data/run_status.json", "data/peers.json"], "units": list(PEERS["units"])}
    assert _load_peers(None) == {"asked": ["data/run_status.json"], "units": None}


def test_an_unpublished_peers_file_is_remembered_not_retried():
    stub = ("let peersData = null; let peersReady = null; const asked = []; "
            "const fetch = url => { asked.push(url); "
            "return Promise.resolve({ok: true, json: () => Promise.resolve({outputs: {peers_file: false}})}); };")
    assert run(["loadPeers"], "loadPeers().then(() => loadPeers()).then(() => asked)", stub) == ["data/run_status.json"]
