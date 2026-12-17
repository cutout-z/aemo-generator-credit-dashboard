"""Registration corrections (config.CAPACITY_OVERRIDES) reach every reader.

The daily lane's gate failed from 2026-12-15 on HUMEV: AEMO dispatched Hume's
VIC DUID at 40 MW on 9-13 Nov 2026 against its 29 MW (one unit) registration,
a daily CF of 1.35 that breaches the 1.25 hydro bound. Hume's two 29 MW units
run under either regional DUID, so HUMEV takes the station total like HUMENSW.
"""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from src import config, download_metadata
from src.main import apply_capacity_overrides_to_history
from tests.page_js import run

PAGE = Path(__file__).resolve().parent.parent / "docs" / "index.html"

HOURS_PER_DAY = 24
HYDRO_DAILY_CF_BOUND = 1.25  # tests/test_outputs.py::test_daily_capacity_factor_range

# HUMEV's daily CF as the lane logged it, against the 29 MW registration.
HUMEV_NOV_2026 = {"2026-11-10": 1.3517, "2026-11-11": 1.3483, "2026-11-12": 1.2833}
HUME_REGISTERED_MW = 29.0


def test_hume_takes_the_station_total_under_both_regional_duids():
    assert config.CAPACITY_OVERRIDES.get("HUMEV") == config.CAPACITY_OVERRIDES["HUMENSW"] == 58.0


def test_humev_november_days_clear_the_hydro_bound():
    """main.py Step 3b-fix recomputes the stored history from generation and the override."""
    days = sorted(HUMEV_NOV_2026)
    daily = pd.DataFrame({
        "duid": ["HUMEV"] * len(days),
        "date": days,
        "daily_generation_mwh": [HUMEV_NOV_2026[d] * HUME_REGISTERED_MW * HOURS_PER_DAY for d in days],
        "daily_capacity_factor": [HUMEV_NOV_2026[d] for d in days],
    })
    nov_mwh = float(daily["daily_generation_mwh"].sum())
    monthly = pd.DataFrame({
        "duid": ["HUMEV"], "month": ["2026-11"], "generation_mwh": [nov_mwh],
        "capacity_factor": [round(nov_mwh / (HUME_REGISTERED_MW * 30 * HOURS_PER_DAY), 4)],
    })

    corrected = apply_capacity_overrides_to_history(monthly, daily, config.CAPACITY_OVERRIDES)

    assert corrected == len(days) + 1
    over = daily[daily["daily_capacity_factor"] > HYDRO_DAILY_CF_BOUND]
    assert over.empty, over.to_dict("records")
    # Half the registered-capacity CF: the station total is twice one unit.
    assert daily["daily_capacity_factor"].tolist() == [round(HUMEV_NOV_2026[d] / 2, 4) for d in days]
    assert monthly["capacity_factor"].iloc[0] == round(nov_mwh / (58.0 * 30 * HOURS_PER_DAY), 4)


def test_cached_metadata_gets_the_overrides(tmp_path, monkeypatch):
    """A generators.feather cached before an override was added still holds the
    registered figure; loading it must apply the correction, or the unit page
    shows one capacity while its CF is computed on another."""
    pd.DataFrame(
        {
            "DUID": ["GENA", "GENB"],
            "REGION": ["VIC1", "NSW1"],
            "FUEL_CATEGORY": ["Hydro", "Hydro"],
            "CAPACITY_MW": [29.0, 50.0],
        }
    ).to_feather(tmp_path / "generators.feather")
    monkeypatch.setattr(config, "CAPACITY_OVERRIDES", {"GENA": 58.0})

    out = download_metadata.fetch_generators(str(tmp_path))

    assert out.set_index("DUID")["CAPACITY_MW"].to_dict() == {"GENA": 58.0, "GENB": 50.0}
    # The cache is rewritten, so the processed-cache copy published from it is corrected too.
    cached = pd.read_feather(tmp_path / "generators.feather")
    assert cached.set_index("DUID")["CAPACITY_MW"].to_dict() == {"GENA": 58.0, "GENB": 50.0}


def _shared_notes(capacity: dict[str, float]) -> list[str]:
    html = PAGE.read_text()
    prelude = re.search(r"^const SHARED_CAPACITY = .*;$", html, re.M).group(0)
    entries = [{"duid": d, "capacity_mw": mw} for d, mw in capacity.items()]
    return run(["sharedCapacityNotes"], f"sharedCapacityNotes({entries!r})", prelude=prelude)


def test_a_portfolio_holding_both_hume_duids_says_it_counts_hume_twice():
    """HUMENSW and HUMEV each carry Hume's 58 MW, so together a portfolio counts 116 MW."""
    page_groups = re.search(r"^const SHARED_CAPACITY = .*;$", PAGE.read_text(), re.M).group(0)
    assert "'HUMENSW', 'HUMEV'" in page_groups and "mw: 58" in page_groups
    assert config.CAPACITY_OVERRIDES["HUMENSW"] == config.CAPACITY_OVERRIDES["HUMEV"] == 58.0
    assert _shared_notes({"HUMENSW": 58.0, "HUMEV": 58.0, "GENA": 10.0}) == [
        "HUMENSW and HUMEV are one 58 MW station (Hume), counted here as 116 MW: "
        "the portfolio's capacity reads high and its capacity factor low"
    ]
    # The figure is the members' own capacity: data published before the HUMEV override says 87.
    assert "counted here as 87 MW" in _shared_notes({"HUMENSW": 58.0, "HUMEV": 29.0})[0]
    assert _shared_notes({"HUMEV": 58.0, "GENA": 10.0}) == []
