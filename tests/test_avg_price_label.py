"""The "regional average" is over the unit's own intervals; say so (L5).

aggregate_month takes mean(RRP) over the intervals a unit reported SCADA, so
units with gaps differ from the region (Aug 2026: ERB02 $72.14 vs $75.71 for
116 of 122 NSW units). The page called it the regional time-weighted average.
"""

import json

import pytest

from tests.page_js import run

ROOT = __import__("pathlib").Path(__file__).resolve().parent.parent


def test_export_header_names_the_basis():
    rows = run(["avgRrpBasis", "buildMonthlyRows"], """buildMonthlyRows({monthly: {
        months: ['2026-08'], generation_mwh: [1], revenue_aud: [1], capacity_factor: [0.1],
        captured_price: [70], avg_rrp: [72.14], price_capture_ratio: [0.97]}})""")
    assert rows[0]["Avg Regional RRP, unit intervals ($/MWh)"] == 72.14
    assert "Avg Regional RRP ($/MWh)" not in rows[0]


def test_price_capture_copy_names_the_basis():
    page = (ROOT / "docs" / "index.html").read_text()
    assert "'Regional average (unit intervals)'" in page
    assert "simple time-weighted regional average" not in page
    assert "over the intervals this unit reported SCADA" in page


def _export_header(doc):
    row = run(["avgRrpBasis", "buildMonthlyRows"], f"buildMonthlyRows({json.dumps(doc)})")[0]
    return [k for k in row if k.startswith("Avg Regional RRP")]


def _chart_label(doc):
    return run(["avgRrpBasis", "avgRrpLabel"], f"avgRrpLabel({json.dumps(doc)})")


MONTH = {"months": ["2026-08"], "avg_rrp": [72.14]}


@pytest.mark.parametrize("doc, basis", [
    ({"duid": "ERB02", "monthly": MONTH}, "unit intervals"),
    # A station or portfolio averages its members (credit-20261217-35): weighted by generation
    # once the lane marks it, a plain mean of the members in data published before.
    ({"type": "station", "monthly": {**MONTH, "avg_rrp_weighting": "generation"}}, "generation-weighted"),
    ({"type": "portfolio", "monthly": {**MONTH, "avg_rrp_weighting": "generation"}}, "generation-weighted"),
    ({"type": "station", "monthly": MONTH}, "mean of member units"),
    ({"type": "portfolio", "monthly": MONTH}, "mean of member units"),
])
def test_export_header_and_chart_label_name_the_basis_per_page_type(doc, basis):
    assert _export_header(doc) == [f"Avg Regional RRP, {basis} ($/MWh)"]
    label = _chart_label(doc)
    assert basis in label
    if doc.get("type"):
        assert "unit intervals" not in label


@pytest.mark.parametrize("doc, says, never", [
    ({"duid": "ERB02", "monthly": MONTH}, "this unit’s own intervals", "generation-weighted"),
    ({"type": "station", "monthly": {**MONTH, "avg_rrp_weighting": "generation"}}, "generation-weighted", "plain mean"),
    ({"type": "station", "monthly": MONTH}, "plain mean of the member units’ averages", "generation-weighted"),
    ({"type": "portfolio", "monthly": {**MONTH, "avg_rrp_weighting": "generation"}}, "generation-weighted", "plain mean"),
])
def test_price_capture_tooltip_states_the_basis_the_file_was_built_on(doc, says, never):
    # The legend and the export named the basis per file, but the tooltip said every station
    # weighted by generation, which an unmarked (older) station file does not.
    note = run(["avgRrpBasis", "avgRrpBasisNote"], f"avgRrpBasisNote({json.dumps(doc)})")
    assert says in note
    assert never not in note


def test_price_capture_tooltip_sentence_is_filled_per_page():
    page = (ROOT / "docs" / "index.html").read_text()
    assert "<span data-avg-rrp-basis></span>" in page
    assert "basisNote.textContent = avgRrpBasisNote(data)" in page
    # No unconditional claim left in the static copy.
    assert "A station or portfolio weights each member's average by its generation" not in page
