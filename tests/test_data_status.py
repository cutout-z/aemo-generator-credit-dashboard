"""The app bar dates the data and says when it is stale (estate review 2026-12-17).

The daily lane failed on 15 and 16 Dec 2026 and the page gave no sign: it showed
neither a run date nor a failure. A failed run is never published (the lane commits
only after its test gate passes), so the page judges staleness itself from the last
published run_status.json: "Data to <month> · updated <NEM date>", and "Stale" with
the reasons when that run is over 36 hours old or the next month is overdue.
"""

import re
from pathlib import Path

from tests.page_js import run

PAGE = Path(__file__).resolve().parent.parent / "docs" / "index.html"


def _prelude() -> str:
    """The page's own constants, so the test runs the values the page ships."""
    html = PAGE.read_text()
    names = ("MONTH_ABBR", "STALE_RUN_HOURS", "MONTH_DUE_DAYS", "DAY_MS")
    return "\n".join(re.search(rf"^const {n} = .*;$", html, re.M).group(0) for n in names)


def _status(manifest: str, now: str):
    return run(["dataStatus", "fmtMonthLong"], f"dataStatus({manifest}, Date.parse({now!r}))",
               prelude=_prelude())


# The last run published before the lane failed (docs/data/run_status.json at bf9721cce).
LAST_GOOD = "{run: {finished_utc: '2026-12-14T21:19:34Z'}, guards: {monthly_age_days: 44}, outputs: {%s}}"


def test_fresh_run_names_its_month_and_nem_date():
    s = _status(LAST_GOOD % "data_through_month: '2026-10'", "2026-12-15T12:00:00Z")
    assert s == {"through": "2026-10", "updated": "15 Dec 2026", "stale": False, "reasons": []}


def test_two_failed_runs_read_stale():
    # 17 Dec 2026, after the 15 and 16 Dec runs failed their gate and published nothing.
    s = _status(LAST_GOOD % "data_through_month: '2026-10'", "2026-12-17T05:00:00Z")
    assert s["stale"] and s["reasons"] == ["the last update ran 2 days ago (the update runs daily)"]


def test_overdue_month_reads_stale_even_with_a_recent_run():
    fresh_run = "{run: {finished_utc: '%s'}, outputs: {data_through_month: '2026-10'}}"
    # November ended 30 Nov; 35 days later it is still within AEMO's publication window.
    assert not _status(fresh_run % "2027-01-04T00:00:00Z", "2027-01-04T06:00:00Z")["stale"]
    s = _status(fresh_run % "2027-01-05T21:00:00Z", "2027-01-06T01:00:00Z")
    assert s["stale"] and s["reasons"] == ["Nov 2026 is expected from AEMO by now but not here yet"]


def test_older_manifest_month_comes_from_the_freshness_guard_age():
    assert _status(LAST_GOOD % "", "2026-12-15T12:00:00Z")["through"] == "2026-10"
    # Either end of the day the guard counts in: Oct 31 + 45 days, just after midnight and just before.
    for finished, age in (("2026-12-15T00:10:00Z", 45), ("2026-12-15T23:50:00Z", 45)):
        m = "{run: {finished_utc: '%s'}, guards: {monthly_age_days: %d}}" % (finished, age)
        assert _status(m, finished)["through"] == "2026-10"


def test_no_manifest_shows_nothing():
    assert _status("null", "2026-12-15T12:00:00Z") is None
    assert _status("{run: {}}", "2026-12-15T12:00:00Z") is None


def _view(status: str):
    return run(["dataStatusView", "fmtMonthLong"], f"dataStatusView({status})", prelude=_prelude())


def test_a_missing_or_unreadable_manifest_says_the_status_is_unavailable():
    v = _view("null")
    assert v["html"] == "Update status unavailable" and not v["stale"] and v["note"] == ""


def test_stale_reasons_are_shown_in_words_not_only_on_hover():
    v = _view("{through: '2026-10', updated: '15 Dec 2026', stale: true, "
              "reasons: ['the last update ran 2 days ago (the update runs daily)']}")
    assert v["note"] == "Stale data: the last update ran 2 days ago (the update runs daily)."
    assert "Stale: data to Oct 2026" in v["html"] and "Updated 15 Dec 2026" in v["html"]
    fresh = _view("{through: '2026-10', updated: '15 Dec 2026', stale: false, reasons: []}")
    assert fresh["note"] == "" and fresh["html"].startswith('<span class="flex items-center gap-1.5">Data to Oct 2026')


def test_status_line_is_wired():
    page = PAGE.read_text()
    assert 'id="dataStatus"' in page and 'id="dataStaleNote"' in page
    # A fetch or JSON error renders "unavailable" too, not the placeholder.
    assert "r.ok ? r.json() : null).catch(() => null).then(m => {\n    renderDataStatus(dataStatus(m, Date.now()));" in page
    assert "note.hidden = !v.note;" in page
