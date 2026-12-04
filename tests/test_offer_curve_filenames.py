"""Offer-curve file names are injective and the page fetches the file the build writes.

docs/data/offer_curves/{name}.json was named by its own rule (only '/' -> '_'), so 'W/HOE#1' and a
DUID 'W_HOE#1' shared one file and the last writer won. Generator files had the same flaw until
#41 made _safe_filename injective; offer-curve files now use that same rule, the page fetches them
by index.json's "file" key (as it does generator files), and files under an old name are pruned.
"""
import json
import shutil
from pathlib import Path
from urllib.parse import unquote

import pandas as pd
import pytest

pytest.importorskip("hypothesis")
from hypothesis import example, given, settings, strategies as st  # noqa: E402

from src.generate_json import _safe_filename  # noqa: E402
from src.offer_curves import write_offer_curve_files  # noqa: E402
from tests import page_js  # noqa: E402
from tests.hypothesis_profile import load_gate_profile  # noqa: E402

load_gate_profile()

# Upper case only: a default macOS volume is case-insensitive, NEMWEB DUIDs are upper case.
DUIDS = st.sets(st.text(alphabet="AB19/#\\_-%", min_size=1, max_size=6), min_size=1, max_size=8)


def _curves(duids) -> pd.DataFrame:
    """One day stack per DUID; each DUID's MW is its position, so files can be told apart."""
    return pd.DataFrame([
        {"duid": d, "month": "2026-11", "date": "2026-11-30", "band": 1, "price": 10.0, "cum_mw": float(i + 1)}
        for i, d in enumerate(sorted(duids))
    ])


def _write(duids, out: Path) -> dict[str, float]:
    write_offer_curve_files(_curves(duids), str(out))
    return {
        p.stem: json.loads(p.read_text())["days"][0]["stack"][0][1]
        for p in (out / "offer_curves").glob("*.json")
    }


@given(DUIDS)
@example({"W/HOE#1", "W_HOE#1"})
@example({"A/1", "A_1"})
def test_distinct_duids_never_share_an_offer_curve_file(tmp_path_factory, duids):
    out = tmp_path_factory.mktemp("oc")
    files = _write(duids, out)
    assert len(files) == len(duids)
    want = {_safe_filename(d): float(i + 1) for i, d in enumerate(sorted(duids))}
    assert files == want     # one rule: the generator files' _safe_filename


def _page_url(duid: str, index: list[dict]) -> str:
    return page_js.run(["offerCurveUrl"], f"offerCurveUrl({json.dumps(duid)})",
                       prelude=f"const generators = {json.dumps(index)};")


@settings(max_examples=15)
@given(DUIDS)
@example({"TARONG#1", "W/HOE#1", "W_HOE#1", "A%231"})
def test_page_fetches_the_file_the_writer_wrote(tmp_path_factory, duids):
    """index.json's "file" is _safe_filename(duid) (generate_json); the server percent-decodes the URL."""
    out = tmp_path_factory.mktemp("oc")
    files = _write(duids, out)
    index = [{"duid": d, "file": _safe_filename(d)} for d in duids]
    for i, d in enumerate(sorted(duids)):
        url = _page_url(d, index)
        assert url.startswith("data/offer_curves/") and url.endswith(".json")
        name = unquote(url[len("data/offer_curves/"):-len(".json")])
        assert "/" not in url[len("data/offer_curves/"):] and "#" not in url, url
        assert files.get(name) == float(i + 1), (d, url)


def test_files_under_an_old_name_are_pruned(tmp_path):
    """The next build removes the old-scheme files (and files of units it no longer writes)."""
    oc = tmp_path / "offer_curves"
    oc.mkdir()
    stale = {"days": [{"date": "2026-10-01", "stack": [[1.0, 1.0]]}]}
    for old in ("TARONG#1", "W_HOE#1", "RETIRED1"):
        (oc / f"{old}.json").write_text(json.dumps(stale))
    _write({"TARONG#1", "W/HOE#1", "BW01"}, tmp_path)
    assert sorted(p.stem for p in oc.glob("*.json")) == ["BW01", "TARONG%231", "W%2FHOE%231"]


def test_an_empty_run_prunes_nothing(tmp_path):
    oc = tmp_path / "offer_curves"
    oc.mkdir()
    (oc / "BW01.json").write_text("{}")
    assert write_offer_curve_files(_curves(set()), str(tmp_path)) == 0
    assert [p.name for p in oc.glob("*.json")] == ["BW01.json"]
