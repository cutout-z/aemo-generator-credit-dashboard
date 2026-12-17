"""Constraint table: one row per constraint ID, summed like the heatmap (credit-20261217-16).

Each month's constraint rows carry the description AEMO published that month. Grouping
the table by (ID, description) split a re-described ID into two rows that each
understated the heatmap total (ARWF1 V_NWVIC_GFT1_750: 300.7 h vs 366.5 h) and used two
of the 15 slots (BARKIPS1 listed #BARKIPS1_D_E twice).
"""

import pandas as pd

from src.generate_json import _add_constraints_doc


def _rows(rows):
    return pd.DataFrame(rows, columns=["month", "constraint_id", "description", "hours_bound"])


def test_redescribed_id_is_one_row_with_the_heatmap_total_and_latest_description():
    data = _rows([
        ("2026-08", "V_GFT_750", "Limit total output to 750 MW", 100.0),
        ("2026-09", "V_GFT_750", "Limit total output to 750 MW", 50.0),
        ("2026-10", "V_GFT_750", "Limit total output of four wind farms to 750 MW", 20.0),
        ("2026-09", "N_OTHER", "Other constraint", 120.0),
    ])
    doc = {}
    _add_constraints_doc(doc, data)
    top = doc["constraints"]["top_constraints"]
    ids = [r["id"] for r in top]
    assert ids.count("V_GFT_750") == 1
    row = next(r for r in top if r["id"] == "V_GFT_750")
    assert row["total_hours"] == 170.0
    assert row["total_hours"] == sum(doc["constraints"]["heatmap"]["constraints"]["V_GFT_750"])
    assert row["description"] == "Limit total output of four wind farms to 750 MW"
    # Ranked by the summed hours: the re-described ID (170 h) is above the 120 h one.
    assert ids == ["V_GFT_750", "N_OTHER"]


def test_latest_description_skips_a_blank_month():
    data = _rows([
        ("2026-08", "X1", "Named in August", 5.0),
        ("2026-09", "X1", "", 5.0),
    ])
    doc = {}
    _add_constraints_doc(doc, data)
    assert doc["constraints"]["top_constraints"] == [
        {"id": "X1", "description": "Named in August", "total_hours": 10.0}
    ]


def test_a_redescribed_id_takes_one_of_the_fifteen_slots():
    rows = [("2026-09", "DUP", "old text", 50.0), ("2026-10", "DUP", "new text", 50.0)]
    rows += [("2026-10", f"C{i:02d}", "c", 60.0 - i) for i in range(15)]
    doc = {}
    _add_constraints_doc(doc, _rows(rows))
    ids = [r["id"] for r in doc["constraints"]["top_constraints"]]
    assert len(ids) == 15 and len(set(ids)) == 15
    assert ids[0] == "DUP"  # 100 h summed beats every single-description row
