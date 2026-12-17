"""A corrected unit's capacity is marked as ours, not the Registration List's (#49 M1).

src/config.py CAPACITY_OVERRIDES replaces a stale or unit-level registration
(HUMENSW 29 -> 58 MW, LOYYB1/2 500 -> 580 MW). The published files carried only
the corrected figure, so the page called it AEMO's registered capacity and flagged
HUMENSW "Registered 2.00x Gen Info" for a gap the correction itself made. The
files now carry a marker with the List's own figure, kept beside the correction.
"""

import json

import pandas as pd

from src.download_metadata import _with_registration_capacity
from src.generate_json import generate_all


def _row(duid, station, cap, listed, fuel="Coal"):
    return {"DUID": duid, "STATION_NAME": station, "REGION": "VIC1", "FUEL_SOURCE": fuel,
            "FUEL_CATEGORY": fuel, "TECHNOLOGY": "Steam Sub-Critical", "CAPACITY_MW": cap,
            "REGISTRATION_CAPACITY_MW": listed, "DISPATCH_TYPE": "Generator"}


def _frame():
    return pd.DataFrame([
        _row("LOYYB1", "Loy Yang B", 580.0, 500.0),
        _row("LOYYB2", "Loy Yang B", 580.0, 500.0),
        _row("BW01", "Bayswater", 660.0, 660.0),
    ])


def test_published_files_mark_the_correction(tmp_path):
    gen_dir = tmp_path / "data" / "generators"
    generate_all(_frame(), output_dir=str(gen_dir))

    unit = json.loads((gen_dir / "LOYYB1.json").read_text())
    assert unit["capacity_mw"] == 580.0
    assert unit["capacity_override"] == {"source": "CAPACITY_OVERRIDES", "registration_list_mw": 500.0}
    assert "capacity_override" not in json.loads((gen_dir / "BW01.json").read_text())

    index = json.loads((tmp_path / "data" / "index.json").read_text())
    entries = index["generators"] if isinstance(index, dict) else index
    by_duid = {e["duid"]: e for e in entries}
    assert by_duid["LOYYB1"]["capacity_override"]["registration_list_mw"] == 500.0
    assert "capacity_override" not in by_duid["BW01"]

    station_files = [p for p in gen_dir.glob("station_*.json")]
    assert len(station_files) == 1
    station = json.loads(station_files[0].read_text())
    assert station["capacity_override"] == {"source": "CAPACITY_OVERRIDES", "duids": ["LOYYB1", "LOYYB2"]}
    station_entry = next(e for e in entries if e.get("type") == "station")
    assert station_entry["capacity_override"]["duids"] == ["LOYYB1", "LOYYB2"]


def test_old_cache_leaves_a_corrected_units_list_figure_unknown():
    old = _frame().drop(columns=["REGISTRATION_CAPACITY_MW"])
    out = _with_registration_capacity(old).set_index("DUID")["REGISTRATION_CAPACITY_MW"]
    assert pd.isna(out["LOYYB1"]) and pd.isna(out["LOYYB2"])  # only the correction was cached
    assert out["BW01"] == 660.0
