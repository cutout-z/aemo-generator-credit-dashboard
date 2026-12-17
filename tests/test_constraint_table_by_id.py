"""Constraint table: one row per constraint ID, summed like the heatmap (credit-20261217-16).

Each month's constraint rows carry the description AEMO published that month. Grouping
the table by (ID, description) split a re-described ID into two rows that each
understated the heatmap total (ARWF1 V_NWVIC_GFT1_750: 300.7 h vs 366.5 h) and used two
of the 15 slots.

A rewording is not a new limit, but AEMO also reuses an ID for a different limit: merging
those relabelled hours (GPWFWST2 #GPWFWST2_E1: 216.7 of 257.1 h were bound at <= 5 MW, and
the merged row read <= 126). Rows whose limit figures differ stay apart, and the rows of an
ID still add up to its heatmap line.
"""

import pandas as pd
import pytest

from src.generate_json import _add_constraints_doc, _constraint_limit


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


def _id_rows_add_up_to_the_heatmap(doc):
    c = doc["constraints"]
    totals = {}
    for r in c["top_constraints"]:
        totals[r["id"]] = totals.get(r["id"], 0) + r["total_hours"]
    assert set(totals) == set(c["heatmap"]["constraints"])
    for cid, hours in c["heatmap"]["constraints"].items():
        assert round(totals[cid], 1) == round(sum(hours), 1), cid


# The published rows, as constraint_aggregates.feather holds them today.
GPWFWST2_E1 = [
    ("2026-01", "#GPWFWST2_E1", "VGP22G.ENERGY * 1 <= 5 (Wt = 360)", 216.7),
    ("2026-05", "#GPWFWST2_E1", "VGP22G.ENERGY * 1 <= 126 (Wt = 360)", 2.7),
    ("2026-06", "#GPWFWST2_E1", "VGP22G.ENERGY * 1 <= 126 (Wt = 360)", 14.7),
    ("2026-07", "#GPWFWST2_E1", "VGP22G.ENERGY * 1 <= 126 (Wt = 360)", 13.8),
    ("2026-08", "#GPWFWST2_E1", "VGP22G.ENERGY * 1 <= 126 (Wt = 360)", 9.2),
]
BARKIPS1_D_E = [
    (m, "#BARKIPS1_D_E", "SBPS1B.ENERGY * 1 = 72 (Wt = 755)", h) for m, h in [
        ("2024-04", 3.0), ("2024-05", 0.7), ("2024-08", 0.4), ("2024-09", 1.1), ("2024-11", 0.3),
        ("2025-04", 0.5), ("2025-06", 3.8), ("2025-09", 0.5), ("2025-10", 2.0), ("2025-11", 26.5),
        ("2026-01", 0.5)]
] + [
    (m, "#BARKIPS1_D_E", "SBPS1B.ENERGY * 1 = 32 (Wt = 755)", h) for m, h in [
        ("2026-04", 1.0), ("2026-05", 5.1), ("2026-07", 5.6), ("2026-08", 0.4), ("2026-09", 0.4)]
] + [("2026-10", "#BARKIPS1_D_E", "SBPS1B.ENERGY * 1 = 96 (Wt = 755)", 0.2)]


def test_gpwfwst2_hours_at_5_mw_are_not_relabelled_126():
    doc = {}
    _add_constraints_doc(doc, _rows(GPWFWST2_E1))
    rows = [(r["description"], r["total_hours"]) for r in doc["constraints"]["top_constraints"]]
    assert rows == [
        ("VGP22G.ENERGY * 1 <= 5 (Wt = 360)", 216.7),
        ("VGP22G.ENERGY * 1 <= 126 (Wt = 360)", 40.4),
    ]
    _id_rows_add_up_to_the_heatmap(doc)


def test_barkips1_keeps_one_row_per_limit():
    doc = {}
    _add_constraints_doc(doc, _rows(BARKIPS1_D_E))
    rows = [(r["description"], r["total_hours"]) for r in doc["constraints"]["top_constraints"]]
    assert rows == [
        ("SBPS1B.ENERGY * 1 = 72 (Wt = 755)", 39.3),
        ("SBPS1B.ENERGY * 1 = 32 (Wt = 755)", 12.5),
        ("SBPS1B.ENERGY * 1 = 96 (Wt = 755)", 0.2),
    ]
    _id_rows_add_up_to_the_heatmap(doc)


def test_a_split_id_lists_every_limit_and_ranks_by_the_id_total():
    # The 15 IDs are the heatmap's; a split ID lists all its rows, so the table adds up to it
    # even when one of its limits alone has fewer hours than another ID.
    rows = GPWFWST2_E1 + [("2026-08", f"C{i:02d}", "c", 100.0 - i) for i in range(15)]
    doc = {}
    _add_constraints_doc(doc, _rows(rows))
    ids = [r["id"] for r in doc["constraints"]["top_constraints"]]
    assert ids[:2] == ["#GPWFWST2_E1", "#GPWFWST2_E1"]
    assert len(set(ids)) == 15 and "C14" not in ids
    _id_rows_add_up_to_the_heatmap(doc)


@pytest.mark.parametrize("old, new", [
    # ARWF1 V_NWVIC_GFT1_750, reworded in 2026-09 with the same 750 MW limit.
    ("Limit total output of Ararat, Crowlands, Bulgana, Murra Warra 1 & 2 and Waubra wind farms to 750 MW",
     "Limit total output of Ararat, Crowlands, Bulgana (including BESS), Murra Warra 1 & 2 and Waubra "
     "wind farms to 750 MW"),
    # A line number written two ways is not a limit.
    ("Out=Nil, limit Wagga to Lower Tumut (051) 330kV line flow to avoid voltage collapse post contingency "
     "trip of line 051, Feedback",
     "Out=Nil, limit Wagga to Lower Tumut (051) 330kV line flow to avoid voltage collapse post contingency "
     "trip of line 51, Feedback"),
    # The outage list's line number after "Out=" is not a limit either.
    ("Out=  808 (Palmwoods to South Pine)+ 813 (Calliope River to Woolooga)275kV Fdrs",
     "Out=  H9 Palmwoods - H2 South Pine (808) + H67 Calliope River - H6 Gin Gin (813/1) 275kV feeders"),
])
def test_a_rewording_with_the_same_limit_is_one_row(old, new):
    assert _constraint_limit(old) == _constraint_limit(new)
    doc = {}
    _add_constraints_doc(doc, _rows([("2026-08", "X", old, 10.0), ("2026-09", "X", new, 5.0)]))
    assert doc["constraints"]["top_constraints"] == [{"id": "X", "description": new, "total_hours": 15.0}]


@pytest.mark.parametrize("text, limit", [
    ("VGP22G.ENERGY * 1 <= 5 (Wt = 360)", (("<=", 5.0),)),
    ("SBPS1B.ENERGY * 1 = 32 (Wt = 755)", (("=", 32.0),)),
    ("Limit Yatpool solar farm upper limit to 25 MW", (("<=", 25.0),)),
    ("Limit Aldoga Solar farm to zero MW", (("<=", 0.0),)),
    ("Limit Kennedy Energy park to 70%", (("<=", 70.0),)),
    # A unit count or a flow threshold is a condition, not the limit.
    ("Limit 70% to Kaban WF if Stan>=2+Stan+Cal>=3+Glad>=2+ (Stan+Cal+Glad) >=7,Kar >=2, "
     "NQLD>350&370(AVG),Ross_FN>150&170(AVG)(80% if Haughton Syncon ON) 2", (("<=", 70.0), ("<=", 80.0))),
    ("Out = NIL, limit flow > 350 MW on line X to 200 MW", (("<=", 200.0),)),
    ("", ()),
])
def test_constraint_limit_reads_the_figure_limited_to(text, limit):
    assert _constraint_limit(text) == limit


def test_the_comparison_sense_is_part_of_the_limit():
    # An upper limit of 50 and a lower limit of 50 are different limits (review L1).
    assert _constraint_limit("X.ENERGY * 1 <= 50 (Wt = 360)") == (("<=", 50.0),)
    assert _constraint_limit("X.ENERGY * 1 >= 50 (Wt = 360)") == ((">=", 50.0),)
    doc = {}
    _add_constraints_doc(doc, _rows([
        ("2026-08", "X", "X.ENERGY * 1 <= 50 (Wt = 360)", 10.0),
        ("2026-09", "X", "X.ENERGY * 1 >= 50 (Wt = 360)", 5.0),
    ]))
    assert [r["total_hours"] for r in doc["constraints"]["top_constraints"]] == [10.0, 5.0]
