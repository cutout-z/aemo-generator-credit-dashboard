"""No summary sentence above the constraint table, on unit or station pages.

The line above the table used to compare a unit's own hold-point cap with its
nameplate, count "own-unit" constraints, or call the top constraint "network
context rather than a unit-specific limit". It matched constraint IDs to units by
substring, so a limit on several units (V_DUNDWF1_2_3_168, NSA_Q_GSTONE34_200) was
read as one unit's, and on station pages one unit's cap was set against the whole
station. The line is gone; the table (the top 15 constraints by hours, with their
descriptions) stays. The box above it shows the data-lag pill and, on a unit page,
the dated cap line of test_unit_cap_line.py; neither appears on these four pages.

The rows are real: the constraint rows published for DUNDWF2, Dundonnell Wind Farm,
GSTONE4 and Gladstone Power Station (fixtures/constraint_rows_dundonnell_gladstone.json).
"""

import json
import re
from pathlib import Path

import pytest

from tests.page_js import PAGE, run

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "constraint_rows_dundonnell_gladstone.json"
DOCS = json.loads(FIXTURE.read_text())

# Helpers the constraint block may call; only those the page defines are loaded,
# so an older page fails on what it renders, not on a missing function.
HELPERS = [
    "constraintLagMonth",
    "constraintMemberDuids",
    "constraintReferencesOwnUnit",
    "constraintWindowLabel",
    "constraintCountIds",
    "fmtMonth",
    "fmtMonthLong",
    "unitCapLimit",
    "unitCapBasis",
    "unitCapRows",
    "unitCapMonths",
    "unitCapHTML",
]

CLAIMS = ("nameplate", "network context", "Own-unit constraints", "Most binding system constraint",
          "Historical binding exposure")


def _constraint_block(page: str) -> str:
    start = page.index("// Binding network constraints")
    end = page.index("// Horizontal bar chart", start)
    return page[start:end] + "}"  # close the panel's open if-block


def _esc(page: str) -> str:
    # The page's esc(); page_js's brace matcher cannot extract it (its regex holds quotes).
    m = re.search(r"function esc\(v\) \{\n.*\n\}", page)
    return m.group(0) if m else ""


def _render(doc: dict, asof=None) -> dict:
    page = PAGE.read_text()
    funcs = [f for f in HELPERS if f"function {f}(" in page]
    prelude = (
        "const MONTH_ABBR = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];\n"
        + _esc(page) + "\n"
        "const generators = [];\n"
        "const els = {};\n"
        "const document = {getElementById: (id) => (els[id] = els[id] || {id, style: {}, innerHTML: ''})};\n"
        f"const constraintsAsof = {json.dumps(asof)};\n"
        f"const data = {json.dumps(doc)};\n"
    )
    block = _constraint_block(page)
    expr = "(() => { " + block + " ; const b = els.constraintSummaryBox; return {html: b.innerHTML, display: b.style.display}; })()"
    return run(funcs, expr, prelude)


@pytest.mark.parametrize("key", ["DUNDWF2", "station_Dundonnell_Wind_Farm", "GSTONE4", "station_Gladstone_Power_Station"])
def test_no_summary_line_on_unit_or_station_page(key):
    box = _render(DOCS[key])
    assert box["html"] == "", f"{key}: box above the constraint table says {box['html']!r}"
    assert box["display"] == "none"


def test_lag_pill_still_shows_alone():
    doc = DOCS["station_Gladstone_Power_Station"]
    box = _render(doc, asof="2026-03")  # generation runs to 2026-10
    assert "data-constraints-lag" in box["html"]
    assert "Constraint data through Mar 2026" in box["html"]
    assert box["display"] == "block"
    for claim in CLAIMS:
        assert claim not in box["html"]


def test_constraint_block_has_no_summary_wording():
    block = _constraint_block(PAGE.read_text())
    for claim in CLAIMS:
        assert claim not in block, claim
