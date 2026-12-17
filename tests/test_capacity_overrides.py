"""Registration corrections (config.CAPACITY_OVERRIDES) reach every reader.

The daily lane's gate failed from 2026-12-15 on HUMEV: AEMO dispatched Hume's
VIC DUID at 40 MW on 9-13 Nov 2026 against its 29 MW (one unit) registration,
a daily CF of 1.35 that breaches the 1.25 hydro bound. Hume's two 29 MW units
run under either regional DUID, so HUMEV takes the station total like HUMENSW.
"""

from __future__ import annotations

import pandas as pd
import pytest

from src import config, download_metadata

HOURS_PER_DAY = 24
HYDRO_DAILY_CF_BOUND = 1.25  # tests/test_outputs.py::test_daily_capacity_factor_range

# HUMEV's daily CF as the lane logged it, against the 29 MW registration.
HUMEV_NOV_2026 = {"2026-11-10": 1.3517, "2026-11-11": 1.3483, "2026-11-12": 1.2833}
HUME_REGISTERED_MW = 29.0


def test_hume_takes_the_station_total_under_both_regional_duids():
    assert config.CAPACITY_OVERRIDES.get("HUMEV") == config.CAPACITY_OVERRIDES["HUMENSW"] == 58.0


@pytest.mark.parametrize("date,raw_cf", sorted(HUMEV_NOV_2026.items()))
def test_humev_november_days_clear_the_hydro_bound(date, raw_cf):
    """main.py Step 3b-fix recomputes daily CF from generation and the override."""
    generation_mwh = raw_cf * HUME_REGISTERED_MW * HOURS_PER_DAY
    capacity = config.CAPACITY_OVERRIDES.get("HUMEV", HUME_REGISTERED_MW)
    cf = round(generation_mwh / (capacity * HOURS_PER_DAY), 4)
    assert cf <= HYDRO_DAILY_CF_BOUND, f"HUMEV {date}: daily CF {cf}"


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
