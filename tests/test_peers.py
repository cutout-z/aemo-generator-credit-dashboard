"""Peer percentiles and the change on last year for the KPI row (finding credit-20261217-50).

The KPI row gave a unit's figures with nothing to read them against, and the
capacity factor chart drew a fixed 25% line for every fuel, a line a battery
(NSW median 5.2%) or a wind farm (VIC median 27.8%) never relates to. src/peers.py
now ranks each unit among units of the same fuel in its region (NEM-wide below
5 others) over one 12-month window, counting only units with all 12 months; the
page shows the rank, the change on the same months a year earlier, and the
peers' median as the chart's line, and shows none of it while peers.json is
unpublished.
"""

import json

import pandas as pd

from src.peers import MIN_PEERS, build_peers, write_peers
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


def _fleet(n, region="VIC1", fuel="Solar", start=0.10):
    return [_doc(f"{region}_{fuel}_{i}", region, fuel, cf=round(start + 0.01 * i, 3)) for i in range(n)]


def test_unit_is_ranked_among_its_region_and_fuel():
    docs = _fleet(8) + _fleet(8, fuel="Wind", start=0.3)
    p = build_peers(docs)
    assert p["window"] == {"start": "2026-01", "end": "2026-12", "months": 12}
    u = p["units"]["VIC1_Solar_7"]           # highest CF of 8 solar units
    assert (u["scope"], u["fuel"], u["n"]) == ("VIC1", "Solar", 7)
    assert u["pct"]["capacity_factor"] == 100 and u["pct"]["generation"] == 100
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


def test_generate_all_writes_peers_json(tmp_path):
    from src.generate_json import generate_all

    duids = [f"S{i}" for i in range(6)]
    generators = pd.DataFrame({
        "DUID": duids, "STATION_NAME": [f"Solar {i}" for i in range(6)], "REGION": ["QLD1"] * 6,
        "FUEL_CATEGORY": ["Solar"] * 6, "CAPACITY_MW": [100.0] * 6,
        "TECHNOLOGY": ["Solar"] * 6, "CONNECTION_POINT": [f"CP{i}" for i in range(6)],
    })
    rows = [(d, m, 1000.0 * (i + 1), 0.01 * (i + 1)) for i, d in enumerate(duids) for m in MONTHS[-12:]]
    monthly = pd.DataFrame(rows, columns=["duid", "month", "generation_mwh", "capacity_factor"])
    monthly["revenue_aud"] = monthly["generation_mwh"] * 50.0
    out = tmp_path / "generators"
    generate_all(generators, monthly_aggregates=monthly, output_dir=str(out))
    p = json.loads((tmp_path / "peers.json").read_text())
    assert p["units"]["S5"]["pct"]["capacity_factor"] == 100
    assert p["units"]["S0"]["scope"] == "QLD1" and p["units"]["S0"]["n"] == 5

    # A metadata-only run writes unit files without monthly data: it leaves peers.json alone.
    before = (tmp_path / "peers.json").read_text()
    generate_all(generators, output_dir=str(out))
    assert (tmp_path / "peers.json").read_text() == before


def test_write_peers_without_rankable_units_writes_nothing(tmp_path):
    gen = tmp_path / "generators"
    gen.mkdir()
    (gen / "A.json").write_text(json.dumps(_doc("A")))
    assert write_peers(gen, tmp_path) is None
    assert not (tmp_path / "peers.json").exists()


# ---- the page ---------------------------------------------------------------------------------

FUNCS = ["fmtMonthLong", "peerFor", "ordinal", "peerRankText", "monthShift", "yoyContext", "signed", "kpiContextHTML"]
PRELUDE = ("const esc = v => String(v == null ? '' : v); const KPI_WINDOW = 12; "
           "const MONTH_ABBR = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];")
PEERS = {"window": {"start": "2026-01", "end": "2026-12", "months": 12}, "mlf_fy": "FY26-27", "min_peers": 5,
         "units": {"U1": {"fuel": "Solar", "scope": "VIC1", "n": 17, "median_cf": 0.1582,
                          "pct": {"generation": 41, "revenue_per_mw": 0, "capacity_factor": 41, "mlf": 15}, "n_mlf": 17},
                   "U2": {"fuel": "Battery", "scope": "NEM", "n": 30, "median_cf": 0.05,
                          "pct": {"generation": 100, "revenue_per_mw": 52, "capacity_factor": 61}}}}


def _ctx(doc, peers=PEERS):
    return run(FUNCS, f"kpiContextHTML({json.dumps(doc)}, {json.dumps(peers)})", PRELUDE)


def _page_doc(duid="U1", **kw):
    d = _doc(duid, **kw)
    d["monthly"]["generation_mwh"] = [100.0] * 12 + [110.0] * 12
    d["monthly"]["capacity_factor"] = [0.20] * 12 + [0.22] * 12
    return d


def test_ranks_and_basis_under_each_kpi():
    c = _ctx(_page_doc())
    assert "41st percentile · 17 VIC1 solar peers" in c["kpiGen"]
    assert "Per MW: Lowest · 17 VIC1 solar peers" in c["kpiRev"]
    assert "41st percentile" in c["kpiCF"] and "15th percentile · 17 VIC1" in c["kpiMLF"]
    assert "Jan 2026 – Dec 2026" in c["foot"] and "its region" in c["foot"] and "per registered MW" in c["foot"]


def test_nem_fallback_is_named():
    c = _ctx(_page_doc("U2", fuel="Battery"))
    assert "Highest · 30 NEM-wide battery peers" in c["kpiGen"]
    assert "the NEM (its region has fewer than 5 others)" in c["foot"]
    assert "data-peer" not in c["kpiMLF"]                          # no MLF rank published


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
    d["monthly"]["generation_mwh"][3] = None                       # a month of last year missing
    y = run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE)
    assert "generation" not in y and y["capacity_factor"] is not None
    d["monthly"] = {k: v[2:] for k, v in d["monthly"].items()}     # 22 months: no full prior year
    assert run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE) is None


def test_revenue_change_uses_one_basis_for_both_years():
    d = _page_doc()
    d["monthly"]["revenue_aud"] = [100.0] * 12 + [100.0] * 12
    d["monthly"]["revenue_loss_adjusted_aud"] = [None] * 12 + [200.0] * 12   # DLF only this year
    y = run(FUNCS, f"yoyContext({json.dumps(d)})", PRELUDE)
    assert y["revenue"] == 0                                       # MLF-only both years, not +100%


def test_stations_compare_only_with_the_same_members_and_portfolios_not_at_all():
    st = _page_doc("station_X", type="station")
    st["monthly"]["capacity_basis_mw"] = [100.0] * 24
    assert run(FUNCS, f"yoyContext({json.dumps(st)})", PRELUDE)["generation"] > 0
    st["monthly"]["capacity_basis_mw"][2] = 60.0                   # a member not yet reporting
    assert run(FUNCS, f"yoyContext({json.dumps(st)})", PRELUDE) is None
    pf = _page_doc("x", type="portfolio")
    assert run(FUNCS, f"yoyContext({json.dumps(pf)})", PRELUDE) is None
    assert _ctx(pf)["foot"] == ""                                  # no rank for a portfolio either


def test_capacity_factor_line_is_the_peer_median_not_25_percent():
    page = PAGE.read_text()
    assert "referenceLine(0.25" not in page
    assert "referenceLine(peer.median_cf, 'Peer median '" in page
    assert "shapes: bench ? [bench.shape] : []" in page
    assert "await loadPeers();" in page


def _load_peers(manifest):
    """Run loadPeers against a stub fetch; return the URLs asked for and what it resolved."""
    stub = ("let peersData = null; let peersReady = null; const asked = []; "
            "const files = {'data/run_status.json': " + json.dumps(manifest) + ", 'data/peers.json': " + json.dumps(PEERS) + "}; "
            "const fetch = url => { asked.push(url); const body = files[url]; "
            "return Promise.resolve({ok: body != null, json: () => Promise.resolve(body)}); };")
    return run(["loadPeers"], "loadPeers().then(d => ({asked, units: d ? Object.keys(d.units) : null}))", stub)


def test_peers_file_is_fetched_only_once_a_run_says_it_was_written():
    unpublished = _load_peers({"outputs": {"generator_files": 581}})
    assert unpublished == {"asked": ["data/run_status.json"], "units": None}
    published = _load_peers({"outputs": {"generator_files": 581, "peers_file": True}})
    assert published == {"asked": ["data/run_status.json", "data/peers.json"], "units": ["U1", "U2"]}
    assert _load_peers(None) == {"asked": ["data/run_status.json"], "units": None}
