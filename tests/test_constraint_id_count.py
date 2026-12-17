"""The constraint summary counts constraints, not table rows (#49 review M2).

The table keeps one row per constraint and limit, so a constraint whose limit changed
spans several rows (#GPWFWST2_E1: <= 5 then <= 126). The summary counted rows and said
GPWFWST1 had 2 own-unit constraints, MCINTYR1 3 and BARKIPS1 10 where the IDs were 1, 1, 8.
"""

import json

from src.generate_json import _add_constraints_doc
from tests.page_js import PAGE, run
from tests.test_constraint_table_by_id import BARKIPS1_D_E, GPWFWST2_E1, _rows


def _count(rows):
    return run(["constraintCountIds"], f"constraintCountIds({json.dumps(rows)})")


def test_a_split_constraint_counts_once():
    doc = {}
    _add_constraints_doc(doc, _rows(GPWFWST2_E1 + BARKIPS1_D_E))
    top = doc["constraints"]["top_constraints"]
    assert len(top) == 5  # 2 + 3 limit rows
    assert _count(top) == 2


def test_the_summary_counts_ids():
    # The summary line (constraintSummaryHTML, credit-20261217-48) counts listed constraints by ID.
    page = PAGE.read_text()
    body = page.split("function constraintSummaryHTML")[1].split("\nfunction ")[0]
    assert "constraintCountIds(tc)" in body
    assert "own.length" not in page
