"""CLI orchestrator for AEMO Generator Credit Dashboard pipeline."""

from __future__ import annotations

import argparse
import gc
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from nemosis.custom_errors import NoDataToReturn

from . import config
from .aggregate import (
    aggregate_constraints_month, aggregate_fcas_prices,
    aggregate_month, aggregate_month_daily, build_mlf_lookup,
    settlement_prices, settles_on_trading_price,
)
from .download_constraints import (
    GENCONDATA_CACHE, REFERENCE_MAX_AGE_DAYS, SPDCP_CACHE,
    fetch_binding_constraints_month, fetch_gencondata,
    fetch_spdconnectionpointconstraint, reference_cache_date,
)
from .download_dispatch import fetch_dispatch_price_month, fetch_trading_price_month
from .download_metadata import fetch_generators
from .download_scada import fetch_dispatchload_month, fetch_scada_month, heal_dispatchload_gaps
from .fetch_mlf import fetch_mlf_data
from .audit_cf import audit_capacity_factors, log_audit_results
from .generate_json import generate_all
from .peers import RULE_VERSION as PEERS_RULE_VERSION
from .lineage import merge_lineage_daily, merge_lineage_monthly, with_predecessor_units
from .processed_cache import publish_processed_cache, restore_processed_cache
from .market_factors import (
    build_market_factors, build_quarterly_summary, check_qed_divergence,
    months_needing_backfill, QED_NEM_SPREAD_AUD_MWH,
)
from .download_bids import fcas_bids_from_raw, fcas_load_bids_from_raw, fetch_bidperoffer_union
from .fcas_factor import compute_fcas_factors, fcas_load_fields, with_fcas_load_columns
from .factor_cache import merge_month_rows
from .loss_factors import fetch_loss_factor_periods
from .offer_curves import (
    OFFER_CURVES_CACHE,
    OFFER_CURVES_DAILY_CACHE,
    OFFER_FACTORS_CACHE,
    OFFER_FACTOR_COMPLETENESS_COLS,
    compute_load_offer_side,
    compute_offer_curves,
    compute_offer_curves_daily,
    compute_offer_features,
    energy_load_volumes_from_raw,
    energy_volumes_from_raw,
    fetch_energy_price_sides,
    keep_most_complete_offer_rows,
    with_load_curve_columns,
    with_load_offer_columns,
    bound_published_curves,
    write_offer_curve_files,
)
from .freshness import check_monthly_freshness, check_daily_freshness
from .generate_market_json import publish_market_json
from .geninfo import run_geninfo_lane
from .network_outages import run_network_outages_lane
from .aer_qa import run_aer_qa_lane
from .run_status import (
    LaneRun,
    build_manifest,
    check_factor_block_continuity,
    read_last_good,
    write_run_manifest,
    STATUS_DEGRADED,
    STATUS_ERROR,
    STATUS_OK,
    STATUS_SKIPPED,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


def _assert_protected_months_unchanged(
    before: pd.DataFrame,
    after: pd.DataFrame,
    mutable_months: set[str],
    *,
    month_col: str,
    label: str,
) -> None:
    """Abort normal updates if settled historical months changed unexpectedly."""
    if before.empty or after.empty or month_col not in before.columns or month_col not in after.columns:
        return

    protected_months = sorted(set(before[month_col].dropna()) - mutable_months)
    if not protected_months:
        return

    before_protected = before[before[month_col].isin(protected_months)]
    after_protected = after[after[month_col].isin(protected_months)]
    columns = sorted(set(before_protected.columns) & set(after_protected.columns))

    before_fp = _dataframe_fingerprint(before_protected[columns])
    after_fp = _dataframe_fingerprint(after_protected[columns])
    if before_fp != after_fp:
        raise RuntimeError(
            f"{label} attempted to change settled months outside the mutable window. "
            "Use --full-refresh only for deliberate audited historical rewrites."
        )

    logger.info(
        "%s settled-history guard: %d protected months unchanged",
        label, len(protected_months),
    )


def _dataframe_fingerprint(df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    stable = df.copy().sort_values(list(df.columns)).reset_index(drop=True)
    return int(pd.util.hash_pandas_object(stable, index=False).sum())


def _settlement_prices_for(
    year: int, month: int, prices: pd.DataFrame, data_dir: Path, rebuild: bool,
) -> pd.DataFrame:
    """Prices revenue is valued at: dispatch prices from 5MS, trading before."""
    if not settles_on_trading_price(year, month):
        return prices
    trading = fetch_trading_price_month(year, month, str(data_dir), rebuild=rebuild)
    return settlement_prices(year, month, prices, trading)


# Constraint data may trail the generation data by this many whole months
# before the run reports the constraints lane degraded (operator alert).
CONSTRAINT_MAX_LAG_MONTHS = 2


def _month_index(label: str) -> int:
    return int(label[:4]) * 12 + int(label[5:7]) - 1


def _constraint_months_to_process(
    window: list[tuple[int, int]], cached_latest: str | None, months_back: int,
) -> list[tuple[int, int]]:
    """Constraint months for an incremental run: the overlap window, extended
    back to the month after the newest cached one, so a lane that was skipped
    for months catches up instead of leaving a gap."""
    if not window:
        return []
    if cached_latest is None:
        return list(window)  # no history: backfill the whole window
    tail = list(window[-months_back:]) if months_back > 0 else []
    nxt = _month_index(cached_latest) + 1
    catch_up = [ym for ym in window if (ym[0] * 12 + ym[1] - 1) >= nxt]
    return sorted(set(tail) | set(catch_up))


# A month that ended more than this many days ago should be in the MMSDM
# monthly archive (AEMO publishes it 12-28 days after month end). Before
# that, a month with no archive or a partial one is the normal state, not a
# failure (audit 2026-10-07, S3-2 / S2-4).
FINISHED_MONTH_GRACE_DAYS = 35


def _month_overdue(label: str, today: datetime | None = None,
                   grace_days: int = FINISHED_MONTH_GRACE_DAYS) -> bool:
    """True when month ``label`` (YYYY-MM) ended more than ``grace_days`` ago."""
    today = today or datetime.now()
    month_end = (pd.Timestamp(label + "-01") + pd.offsets.MonthEnd(0)).to_pydatetime()
    return (today.replace(tzinfo=None) - month_end).days > grace_days


def _run_constraint_step(
    data_dir: Path,
    cp_map: dict,
    *,
    months_back: int,
    full_refresh: bool,
    today: datetime | None = None,
) -> tuple[pd.DataFrame, list[str]]:
    """Step 3b: fetch and aggregate binding constraints. Returns (aggregates, errors).

    Nothing here is swallowed any more (audit 2026-10-07, S1-1 / S2-4): a
    failed GENCONDATA / SPDCONNECTIONPOINTCONSTRAINT pull, a DISPATCHCONSTRAINT
    month that raised, and a month that ended more than
    FINISHED_MONTH_GRACE_DAYS ago with no archive each add an error, which
    makes the constraints lane degraded (and the constraints run exit
    non-zero). The reference tables are re-pulled once their cache is older
    than REFERENCE_MAX_AGE_DAYS (S2-5).
    """
    constraint_path = data_dir / "constraint_aggregates.feather"
    errors: list[str] = []
    all_constraints = pd.DataFrame()
    try:
        gencondata = fetch_gencondata(
            str(data_dir), rebuild=full_refresh,
            max_age_days=REFERENCE_MAX_AGE_DAYS, errors=errors,
        )
        spdcp = fetch_spdconnectionpointconstraint(
            str(data_dir), rebuild=full_refresh,
            max_age_days=REFERENCE_MAX_AGE_DAYS, errors=errors,
        )
        if gencondata.empty or spdcp.empty:
            logger.warning("Skipping constraints: GENCONDATA or SPDCP unavailable")
            errors.append("GENCONDATA or SPDCONNECTIONPOINTCONSTRAINT unavailable")
            return all_constraints, errors

        # Determine months to process for constraints
        constraint_months = _months_to_process(config.CONSTRAINTS_HISTORY_MONTHS, full_refresh)
        if not full_refresh:
            # No existing constraint data: backfill the full history
            # window. Otherwise reprocess the overlap period AND every
            # month after the newest cached one (catch-up after skips).
            cached_latest = None
            if constraint_path.exists():
                cached = pd.read_feather(constraint_path, columns=["month"])
                if not cached.empty:
                    cached_latest = str(sorted(cached["month"].astype(str).unique())[-1])
            constraint_months = _constraint_months_to_process(
                constraint_months, cached_latest, months_back,
            )

        constraint_rows = []
        for year, month in constraint_months:
            label = f"{year}-{month:02d}"
            try:
                dc = fetch_binding_constraints_month(
                    year, month, str(data_dir), rebuild=full_refresh
                )
            except NoDataToReturn as e:
                if _month_overdue(label, today):
                    logger.warning(f"No DISPATCHCONSTRAINT for finished month {label}: {e}")
                    errors.append(f"{label}: no DISPATCHCONSTRAINT archive for a finished month ({e})")
                else:
                    logger.info(f"No DISPATCHCONSTRAINT for {label} yet (not published)")
                continue
            except Exception as e:
                logger.warning(f"DISPATCHCONSTRAINT fetch failed for {label}: {e}")
                errors.append(f"{label}: DISPATCHCONSTRAINT {type(e).__name__}: {e}")
                continue
            try:
                if not dc.empty:
                    mc = aggregate_constraints_month(
                        dc, spdcp, gencondata, cp_map, year, month
                    )
                    if not mc.empty:
                        constraint_rows.append(mc)
            except Exception as e:
                logger.warning(f"Constraint processing failed for {label}: {e}")
                errors.append(f"{label}: constraint aggregation {type(e).__name__}: {e}")

        if constraint_rows:
            new_constraints = pd.concat(constraint_rows, ignore_index=True)
            if constraint_path.exists() and not full_refresh:
                existing_constraints = pd.read_feather(constraint_path)
                existing_constraints_before_update = existing_constraints.copy()
                reprocessed = set(new_constraints["month"].unique())
                existing_constraints = existing_constraints[
                    ~existing_constraints["month"].isin(reprocessed)
                ]
                all_constraints = pd.concat(
                    [existing_constraints, new_constraints], ignore_index=True
                )
                _assert_protected_months_unchanged(
                    existing_constraints_before_update,
                    all_constraints,
                    reprocessed,
                    month_col="month",
                    label="Constraint aggregates",
                )
            else:
                all_constraints = new_constraints
            all_constraints.to_feather(constraint_path)
            logger.info(f"Saved {len(all_constraints)} constraint aggregate rows")
        elif constraint_path.exists():
            all_constraints = pd.read_feather(constraint_path)
    except Exception as e:
        logger.error(f"Constraint aggregation failed: {e}")
        errors.append(f"constraint aggregation failed: {type(e).__name__}: {e}")
    return all_constraints, errors


def _constraints_or_cached(constraints: pd.DataFrame, cache_path: Path) -> tuple[pd.DataFrame, bool]:
    """The constraint frame to publish: this run's, or the cached aggregates when the run has none.

    A constraints run whose GENCONDATA / SPDCONNECTIONPOINTCONSTRAINT fetch came back empty
    used to publish every unit file without its constraints block (2026-10-06, 559fd1115).
    Returns (frame, retained) where retained says the cached history was used instead.
    """
    if (constraints is None or constraints.empty) and Path(cache_path).exists():
        return pd.read_feather(cache_path), True
    return (constraints if constraints is not None else pd.DataFrame()), False


def _constraint_lane(
    constraints: pd.DataFrame, monthly: pd.DataFrame, *, skipped: bool, error: str | None = None,
    retained: bool = False, reference_dir: Path | None = None,
) -> LaneRun:
    """Run-manifest record for the binding-constraint data, with a freshness check.

    The daily lanes pass --skip-constraints, so constraint history stopped at
    2026-03 while generation ran to 2026-08 and nothing said so. The lane now
    reports its as-of month, and is degraded (an operator alert) once it
    trails the newest generation month by more than CONSTRAINT_MAX_LAG_MONTHS.
    """
    lane = LaneRun(source="constraints")
    lane.frame = constraints if constraints is not None else pd.DataFrame()
    if constraints is not None and not constraints.empty and "month" in constraints.columns:
        lane.months_with_data = int(constraints["month"].nunique())
    if skipped:
        lane.status = STATUS_SKIPPED
        lane.note = "explicit --skip-constraints; cached constraint history kept"
    if retained:
        lane.retained = True
        lane.note = "no new constraint data this run; cached constraint history kept"
    if error:
        lane.status = STATUS_DEGRADED
        lane.error = error
    asof = lane.asof_month()
    latest_gen = None
    if monthly is not None and not monthly.empty and "month" in monthly.columns:
        latest_gen = str(sorted(monthly["month"].dropna().astype(str).unique())[-1])
    if latest_gen and (asof is None or _month_index(latest_gen) - _month_index(asof) > CONSTRAINT_MAX_LAG_MONTHS):
        lag = "no constraint data" if asof is None else (
            f"constraint data ends {asof}, "
            f"{_month_index(latest_gen) - _month_index(asof)} months behind generation ({latest_gen})"
        )
        lane.status = STATUS_DEGRADED
        lane.error = "; ".join(e for e in (lane.error, lag) if e)
    if reference_dir is not None:
        # When GENCONDATA / SPDCONNECTIONPOINTCONSTRAINT were last pulled
        # (S2-5): the mapping is only as current as these dates.
        lane.details = {
            "gencondata_cache_date": reference_cache_date(Path(reference_dir) / GENCONDATA_CACHE),
            "spdcp_cache_date": reference_cache_date(Path(reference_dir) / SPDCP_CACHE),
        }
    return lane


def _mlf_tracker_lane(report: dict) -> LaneRun:
    """Run-manifest record for the MLF Tracker summary.csv (audit 2026-10-07, S2-6).

    A failed tracker download used to fall back to the stale cache with only a
    log line, so revenue could be valued on old loss factors with every check
    green. As-of is the newest final FY column (draft FY and the tracker's
    Last-Modified in details); a stale-cache fallback is degraded.
    """
    lane = LaneRun(source="mlf_tracker")
    newest = report.get("newest_fy")
    lane.frame = pd.DataFrame({"edition": [newest]}) if newest else pd.DataFrame()
    lane.attempted_months = 1
    lane.months_with_data = 1 if newest else 0
    lane.details = {
        "source": report.get("source"),
        "last_modified": report.get("last_modified"),
        "draft_fy": report.get("draft_fy"),
    }
    if report.get("source") == "stale_cache":
        lane.status = STATUS_DEGRADED
        lane.retained = True
        lane.error = report.get("error") or "MLF Tracker download failed; stale cache used"
    elif report.get("source") == "cache":
        lane.note = "cached tracker summary used (no --refresh-mlf)"
    return lane


def _loss_factor_lane(report: dict) -> LaneRun:
    """Run-manifest record for DUDETAILSUMMARY loss-factor periods (audit 2026-10-07, S2-6).

    As-of is the archive month the periods came from. Any fallback (a failed
    download with the cache used, a cache more than one archive behind, or no
    periods at all, so revenue uses the tracker's per-FY factor) is degraded.
    """
    lane = LaneRun(source="loss_factors")
    month = report.get("archive_month")
    lane.frame = pd.DataFrame({"edition": [month]}) if month else pd.DataFrame()
    lane.attempted_months = 1
    lane.months_with_data = 1 if month else 0
    lane.details = {"source": report.get("source")}
    errors = list(report.get("errors") or [])
    source = report.get("source")
    if source == "fallback_cache":
        lane.status = STATUS_DEGRADED
        lane.retained = True
        lane.error = "; ".join(errors) or (
            f"no DUDETAILSUMMARY archive newer than the cached {month} reachable"
        )
    elif source in (None, "none"):
        lane.status = STATUS_DEGRADED
        lane.error = "; ".join(errors) or (
            "DUDETAILSUMMARY unavailable and no cache; revenue uses the tracker's per-FY MLF"
        )
    # A battery period without SECONDARY_TLF has no dated export factor, so
    # its revenue uses the tracker's per-FY MLF: degraded, naming the units.
    gaps = list(report.get("export_tlf_missing") or [])
    if gaps:
        lane.details["export_tlf_missing"] = gaps
        lane.status = STATUS_DEGRADED
        gap_note = (
            f"{len(gaps)} BIDIRECTIONAL unit(s) lack SECONDARY_TLF (export MLF); their revenue "
            f"uses the tracker's per-FY MLF: {', '.join(gaps[:20])}"
        )
        lane.error = f"{lane.error}; {gap_note}" if lane.error else gap_note
    return lane


def _constraint_run_failure(lane: LaneRun, *, skip_constraints: bool) -> str | None:
    """Why a run that asked for constraints must exit non-zero, or None.

    Only a run that requested constraints (no --skip-constraints) can fail on
    them; the daily, reference and mlf lanes all skip constraints, so a
    degraded constraints source never reddens them.
    """
    if skip_constraints or lane is None or lane.status == STATUS_OK:
        return None
    return (
        f"constraints requested but the constraints source is {lane.status}: "
        f"{lane.error or 'no details'} (recorded in run_status.json)"
    )


# Market spreads come from the same monthly DISPATCHPRICE archive as the
# generation data, so they should end within days of the daily aggregates.
MARKET_MAX_LAG_DAYS = 7


def _market_lane(
    market_factors: pd.DataFrame,
    months: list[tuple[int, int]],
    daily: pd.DataFrame,
    error: str | None = None,
) -> LaneRun:
    """Run-manifest record for the market-spread lane (market_daily.json).

    It used to be written as ok with asof_month null and 0 attempted months
    whatever happened, so a stalled spread series was invisible. It now
    records the months it read, its as-of month, and is degraded when its last
    day trails the daily generation data by more than MARKET_MAX_LAG_DAYS.
    """
    lane = LaneRun(source="market_factors")
    lane.frame = market_factors if market_factors is not None else pd.DataFrame()
    lane.attempted_months = len(months)
    if lane.frame is not None and not lane.frame.empty and "date" in lane.frame.columns:
        present = set(lane.frame["date"].astype(str).str[:7])
        lane.months_with_data = sum(f"{y}-{m:02d}" in present for y, m in months)
    if error:
        lane.status = STATUS_DEGRADED
        lane.error = error
    last_market = None
    if lane.frame is not None and not lane.frame.empty and "date" in lane.frame.columns:
        last_market = pd.Timestamp(str(lane.frame["date"].astype(str).max()))
    last_daily = None
    if daily is not None and not daily.empty and "date" in daily.columns:
        last_daily = pd.Timestamp(str(daily["date"].astype(str).max()))
    if last_daily is not None and (
        last_market is None or (last_daily - last_market).days > MARKET_MAX_LAG_DAYS
    ):
        lag = "no market spread data" if last_market is None else (
            f"market spreads end {last_market.date()}, "
            f"{(last_daily - last_market).days} days before the daily data ({last_daily.date()})"
        )
        lane.status = STATUS_DEGRADED
        lane.error = "; ".join(e for e in (lane.error, lag) if e)
    return lane


DAILY_WINDOW_DAYS = 365


def trim_daily_window(daily: pd.DataFrame, days: int = DAILY_WINDOW_DAYS) -> pd.DataFrame:
    """Keep the last ``days`` days of daily rows, counted back from the NEWEST DAY.

    The cut used to be today - 365, but the newest day trails today by the
    MMSDM publication lag (~35 days), so the "Last 12 Months" chart showed
    about 332 days (5 Oct 2026: 2025-10-05..2026-08-31).
    """
    if daily is None or daily.empty or "date" not in daily.columns:
        return daily
    latest = pd.Timestamp(str(daily["date"].astype(str).max()))
    cutoff = (latest - timedelta(days=days)).strftime("%Y-%m-%d")
    return daily[daily["date"].astype(str) >= cutoff]


def _months_to_process(months_back: int, full_refresh: bool) -> list[tuple[int, int]]:
    """Determine which (year, month) pairs to process."""
    now = datetime.now()
    # Go back one more month since AEMO data has ~2 week lag
    latest = now - timedelta(days=20)

    if full_refresh:
        start = datetime(latest.year - config.HISTORY_YEARS, latest.month, 1)
    else:
        start = latest - timedelta(days=30 * months_back)

    months = []
    current = datetime(start.year, start.month, 1)
    end = datetime(latest.year, latest.month, 1)
    while current <= end:
        months.append((current.year, current.month))
        if current.month == 12:
            current = datetime(current.year + 1, 1, 1)
        else:
            current = datetime(current.year, current.month + 1, 1)

    return months


# ────────────────────────────────────────────────────────────────────────
# S3-08 optional-source lanes. Each lane records its run state (LaneRun)
# and, when the source fails or delivers nothing new, retains the
# last-known-good factor history from its cache so published per-DUID
# blocks never vanish from a "successful" run. The caller (main) runs the
# factor-block continuity guard before publishing and writes the
# machine-readable run-status manifest for the operator channel.
# ────────────────────────────────────────────────────────────────────────

def _skip_lane_retained(
    lane: LaneRun, cache_path: Path, skip_flag_desc: str,
) -> pd.DataFrame:
    """Explicit operator skip: retain the cache when it exists.

    ``skipped`` lanes are documented operator intent — they appear in the run
    manifest but do not alert. When no cache exists the frame is empty and the
    continuity guard rejects the publish if populated blocks would vanish.
    """
    retained = read_last_good(cache_path)
    lane.status = STATUS_SKIPPED
    if not retained.empty:
        lane.retained = True
        lane.frame = retained
        lane.note = f"{skip_flag_desc}; last-known-good history retained from cache"
    else:
        lane.frame = pd.DataFrame()
        lane.note = f"{skip_flag_desc}; no cache present — nothing retained"
    return lane.frame


def _finalize_factor_lane(
    lane: LaneRun,
    cache_path: Path,
    frames: list[pd.DataFrame],
    errors: list[str],
    *,
    full_refresh: bool,
    label: str,
    no_rows_error: str,
    no_rows_note: str,
    cold_start_error: str,
    completeness_cols: tuple[str, ...] | None = None,
    partial_flag_col: str | None = None,
    today: datetime | None = None,
) -> pd.DataFrame:
    """Persist one lane's fresh per-month facts, or retain the last-known-good.

    S3-08 lane semantics shared by the FCAS / offer-factor / offer-curve
    lanes: ``frames`` = freshly computed per-month fact frames, ``errors`` =
    per-month failures. With facts, the lane merges them into its cache
    through the single persistence owner (S3-07 merge_month_rows) and stays
    ok unless some months failed (then degraded, errors surfaced). Without
    facts the last-known-good history is retained from the cache (degraded —
    blocks kept and stamped retained-stale); with neither facts nor cache the
    lane errors (cold start).

    ``completeness_cols`` (offer lanes; the first column is the lane's
    source-complete flag): the merge never lets a less complete fresh month
    replace a more complete cached one, and a FINISHED month (before
    ``today``'s month) that is still partial after the merge — or that was
    only kept from the cache because the fresh fetch was partial — degrades
    the lane instead of reporting ok.

    ``partial_flag_col`` (FCAS lane): the same finished-month check on a
    source-complete flag, without the merge protection.
    """
    if frames:
        new = pd.concat(frames, ignore_index=True)
        lane.months_with_data = int(new["month"].nunique())
        kept: list[str] = []
        merged = merge_month_rows(
            cache_path, new, full_refresh=full_refresh, label=label,
            completeness_cols=completeness_cols, kept_months=kept,
        )
        lane.frame = merged
        problems = list(errors)
        flag_col = completeness_cols[0] if completeness_cols else partial_flag_col
        if flag_col:
            partial = _partial_finished_months(
                merged, sorted(set(new["month"])), flag_col, today,
            )
            if partial:
                problems.append(
                    f"partial source for finished month(s) {', '.join(partial)}"
                )
        if completeness_cols:
            if kept:
                problems.append(
                    "fresh fetch less complete than cache for "
                    f"{', '.join(kept)} — cached month kept"
                )
        if problems:
            lane.status = STATUS_DEGRADED
            lane.error = "; ".join(problems)
        return merged
    retained = read_last_good(cache_path)
    if not retained.empty:
        lane.retained = True
        lane.frame = retained
        lane.status = STATUS_DEGRADED
        lane.error = "; ".join(errors) if errors else no_rows_error
        if not errors:
            lane.note = no_rows_note
        return retained
    lane.status = STATUS_ERROR
    lane.frame = pd.DataFrame()
    lane.error = "; ".join(errors) if errors else cold_start_error
    return lane.frame


def _partial_finished_months(
    frame: pd.DataFrame,
    months: list[str],
    flag_col: str,
    today: datetime | None = None,
) -> list[str]:
    """Months in ``months`` whose archive is due yet have no source-complete row.

    A month counts once it ended more than FINISHED_MONTH_GRACE_DAYS ago: until
    AEMO publishes its MMSDM archive (12-28 days after month end) a finished
    month is a partial stub by construction. Flagging it from day 1 made the
    offer lane "degraded" for half of every month and buried real alarms
    (audit 2026-10-07, S3-2).
    """
    if frame is None or frame.empty or flag_col not in frame.columns:
        return []
    out = []
    for m in months:
        if not _month_overdue(m, today):
            continue  # running month, or archive not due yet
        flags = frame.loc[frame["month"] == m, flag_col]
        if flags.empty or not flags.fillna(False).astype(bool).any():
            out.append(m)
    return out


def _log_peak_rss(stage: str) -> None:
    """Log the process's peak resident memory so far (Linux VmHWM).

    The daily lane's peak drove the NAS into swap on 2026-10-19 (13 GB) and
    was only seen live in /proc. Logging it after the heavy steps leaves a
    record in the lane log that each run can be checked against.
    """
    import resource
    import sys

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_bytes = peak if sys.platform == "darwin" else peak * 1024  # Linux: KiB
    logger.info("Peak RSS after %s: %.2f GiB", stage, peak_bytes / 2**30)


def _run_optional_factor_lanes(
    data_dir: Path,
    months: list[tuple[int, int]],
    *,
    skip_fcas_factors: bool,
    skip_offer_factors: bool,
    full_refresh: bool,
    load_daily_out: list | None = None,
) -> tuple[
    pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame | None,
    LaneRun, LaneRun, LaneRun,
]:
    """Steps 3e/3e2/3e3 — per-DUID optional-source factor facts (S3-12).

    Month-outer single-decode driver: for each (year, month) the run fetches
    BIDPEROFFER_D and BIDDAYOFFER_D AT MOST ONCE (1+1 nemosis compiler calls
    per month, down from 4+3 spread across the FCAS lane, the offer-factor
    lane and the monthly + daily curve builders) and derives every metric from
    the month's resident frames — FCAS factors (BIDPEROFFER_D FCAS rows),
    offer factors, monthly offer curves and the bounded daily stacks
    (BIDDAYOFFER_D prices + BIDPEROFFER_D ENERGY volumes). Frames are released
    before the next month, so memory stays bounded to one month at a time.
    A thin cached parquet is healed once from its SCHEMA ONLY (no row decode).

    S3-08 per-lane semantics are preserved: explicit ``--skip-*`` retains the
    cache; a total source failure retains the last-known-good history
    (degraded, stamped retained-stale); a partial failure merges the fresh
    months and degrades with the failures surfaced; a cold-start failure
    errors. Each lane's facts are persisted by the single owner
    (merge_month_rows); the returned LaneRuns feed the continuity guard and
    the run-status manifest.

    Returns ``(fcas_factors, offer_factors, offer_curves, offer_curves_daily,
    fcas_lane, offer_lane, curve_lane)`` — ``offer_curves_daily`` is None when
    no daily stacks were computed (skipped lane or failed month), so the
    caller leaves the published per-DUID day files untouched.

    Bidirectional units (batteries): each month also slices the charging
    (LOAD) side's ENERGY and regulation FCAS rows and adds them to the same
    facts as separate ``*_load`` columns (the generating-side columns are
    unchanged). The charging side's daily stacks are appended to
    ``load_daily_out`` when a list is passed. A load-side failure degrades the
    lane, with the error surfaced; it never drops the generating side.
    """
    fcas_cache = data_dir / "fcas_factors.feather"
    offer_cache = data_dir / OFFER_FACTORS_CACHE
    curve_cache = data_dir / OFFER_CURVES_CACHE

    fcas_lane = LaneRun(source="fcas_factors", block="fcas_participation")
    offer_lane = LaneRun(source="offer_factors", block="offers")
    curve_lane = LaneRun(source="offer_curves", block="offer_curve")

    fcas_factors = pd.DataFrame()
    offer_factors = pd.DataFrame()
    offer_curves = pd.DataFrame()
    offer_curves_daily: pd.DataFrame | None = None

    if skip_fcas_factors:
        fcas_factors = _skip_lane_retained(
            fcas_lane, fcas_cache, "explicit --skip-fcas-factors",
        )
    if skip_offer_factors:
        offer_factors = _skip_lane_retained(
            offer_lane, offer_cache, "explicit --skip-offer-factors",
        )
        offer_curves = _skip_lane_retained(
            curve_lane, curve_cache, "explicit --skip-offer-factors",
        )
    if skip_fcas_factors and skip_offer_factors:
        return (fcas_factors, offer_factors, offer_curves, None,
                fcas_lane, offer_lane, curve_lane)

    want_fcas = not skip_fcas_factors
    want_offer = not skip_offer_factors
    cache_dir = str(data_dir)
    # None = auto-heal: inspect the cached parquet's schema and re-download
    # once when it lacks required columns; True = full-refresh re-download.
    rebuild = True if full_refresh else None
    attempted = len(months)

    fcas_frames: list[pd.DataFrame] = []
    offer_frames: list[pd.DataFrame] = []
    curve_frames: list[pd.DataFrame] = []
    daily_frames: list[pd.DataFrame] = []
    fcas_errors: list[str] = []
    offer_errors: list[str] = []
    curve_errors: list[str] = []

    for year, month in months:
        month_label = f"{year}-{month:02d}"
        # Release the previous month's frames BEFORE this month's read. A
        # plain rebinding frees them only after the new read returns, so the
        # last month's raw/bids/prices/volumes (~5 GiB) stayed resident under
        # this month's read: the run's peak (NAS 2026-10-19, VmHWM 13 GB).
        raw = bids = prices = volumes = load_prices = load_volumes = None
        # ONE BIDPEROFFER_D fetch/decode per month, shared by every consumer.
        try:
            raw = fetch_bidperoffer_union(year, month, cache_dir, rebuild=rebuild)
        except Exception as e:
            msg = f"{month_label}: {e}"
            logger.warning("Bid fetch failed for %s: %s", month_label, e)
            if want_fcas:
                fcas_errors.append(msg)
            if want_offer:
                offer_errors.append(msg)
                curve_errors.append(msg)
            continue
        if raw is None or raw.empty:
            continue  # unpublished month / no rows — not a lane failure

        if want_fcas:
            try:
                bids = fcas_bids_from_raw(raw, year, month)
                if bids is not None and not bids.empty:
                    facts = compute_fcas_factors(bids, year, month)
                    bids = None
                    # Charging-side regulation rows (batteries), sliced only
                    # after the generating slice is freed, reduced to a few
                    # numbers per unit and added as separate *_load columns.
                    try:
                        facts = with_fcas_load_columns(
                            facts, fcas_load_fields(fcas_load_bids_from_raw(raw, year, month)),
                        )
                    except Exception as e:
                        fcas_errors.append(f"{month_label}: load side: {e}")
                        logger.warning(
                            "FCAS load-side slice failed for %s: %s", month_label, e,
                        )
                    if not facts.empty:
                        fcas_frames.append(facts)
            except Exception as e:
                fcas_errors.append(f"{month_label}: {e}")
                logger.warning(
                    "FCAS factor computation failed for %s: %s", month_label, e,
                )
            bids = None  # the month's factor rows are all the run keeps

        if want_offer:
            # ONE BIDDAYOFFER_D fetch/decode per month; the ENERGY volumes are
            # sliced from the resident BIDPEROFFER_D frame above — never a
            # second decode of the volume table. A fetch failure for the
            # shared source degrades both offer lanes; compute failures after
            # that degrade only the lane that failed.
            try:
                prices, load_prices = fetch_energy_price_sides(year, month, cache_dir)
                if prices is None or prices.empty:
                    logger.warning(
                        f"BIDDAYOFFER_D {month_label}: no price rows — "
                        "offer lanes skip this month"
                    )
                    continue
                # Charging side first, computed and released before the
                # generating slice, so the month's peak (raw + one ENERGY
                # slice) does not grow by the LOAD slice.
                load_feats = load_curves = None
                try:
                    load_volumes = energy_load_volumes_from_raw(raw, year, month)
                    load_feats, load_curves, load_daily = compute_load_offer_side(
                        load_prices, load_volumes, month_label,
                    )
                    if load_daily_out is not None and not load_daily.empty:
                        load_daily_out.append(load_daily)
                except Exception as e:
                    msg = f"{month_label}: load side: {e}"
                    logger.warning("Offer load side failed for %s: %s", month_label, e)
                    offer_errors.append(msg)
                    curve_errors.append(msg)
                load_prices = load_volumes = load_daily = None
                volumes = energy_volumes_from_raw(raw, year, month)
                raw = None  # every consumer has sliced it
                if volumes is None or volumes.empty:
                    logger.warning(
                        f"Offers {month_label}: prices without volumes — "
                        "offer lanes skip this month"
                    )
                    continue
            except Exception as e:
                msg = f"{month_label}: {e}"
                logger.warning("Bid fetch failed for %s: %s", month_label, e)
                offer_errors.append(msg)
                curve_errors.append(msg)
                continue
            try:  # offer-factor lane
                feats = with_load_offer_columns(
                    compute_offer_features(prices, volumes, month_label), load_feats,
                )
                if not feats.empty:
                    logger.info(
                        f"Offer factors {month_label}: {feats['duid'].nunique()} DUIDs"
                    )
                    offer_frames.append(feats)
            except Exception as e:
                offer_errors.append(f"{month_label}: {e}")
                logger.warning(
                    "Offer factor computation failed for %s: %s", month_label, e,
                )
            try:  # offer-curve lane: monthly + daily share the resident frames
                # in ONE guard — a failed month must not advance the daily
                # window while its monthly curve could not be derived.
                curves = with_load_curve_columns(
                    compute_offer_curves(prices, volumes, month_label), load_curves,
                )
                if not curves.empty:
                    curve_frames.append(curves)
                    logger.info(
                        f"Offer curves {month_label}: {curves['duid'].nunique()} DUIDs"
                    )
                daily = compute_offer_curves_daily(prices, volumes, month_label)
                if not daily.empty:
                    daily_frames.append(daily)
            except Exception as e:
                curve_errors.append(f"{month_label}: {e}")
                logger.warning(
                    "Offer curve computation failed for %s: %s", month_label, e,
                )

    # Each month's offer features are filtered to that month, so adjacent
    # fetches no longer both emit a row for one (duid, month). Should one ever
    # slip through, keep the MOST COMPLETE copy — the old keep-last rule let
    # the next month's one-trading-day stub replace a full month.
    if len(offer_frames) > 1:
        offer_frames = [
            keep_most_complete_offer_rows(pd.concat(offer_frames, ignore_index=True))
        ]

    if want_fcas:
        fcas_lane.attempted_months = attempted
        fcas_factors = _finalize_factor_lane(
            fcas_lane, fcas_cache, fcas_frames, fcas_errors,
            full_refresh=full_refresh, label="FCAS factor",
            no_rows_error="no source rows for any attempted month",
            no_rows_note="source returned no rows (unpublished months?) — "
                         "last-known-good retained",
            cold_start_error="no source rows and no cache to retain (cold start)",
            partial_flag_col="fcas_source_complete",
        )
    if want_offer:
        offer_lane.attempted_months = attempted
        curve_lane.attempted_months = attempted
        offer_factors = _finalize_factor_lane(
            offer_lane, offer_cache, offer_frames, offer_errors,
            full_refresh=full_refresh, label="offer factor",
            no_rows_error="no offer rows for any attempted month",
            no_rows_note="no offer rows (unpublished months?) — last-known-good retained",
            cold_start_error="no offer rows and no cache to retain (cold start)",
            completeness_cols=OFFER_FACTOR_COMPLETENESS_COLS,
        )
        offer_curves = _finalize_factor_lane(
            curve_lane, curve_cache, curve_frames, curve_errors,
            full_refresh=full_refresh, label="offer curve",
            no_rows_error="no offer-curve rows for any attempted month",
            no_rows_note="no offer-curve rows (unpublished months?) — "
                         "last-known-good retained",
            cold_start_error="no offer-curve rows and no cache to retain (cold start)",
            completeness_cols=("source_complete",),
        )
        if daily_frames:
            offer_curves_daily = pd.concat(daily_frames, ignore_index=True)

    return (fcas_factors, offer_factors, offer_curves, offer_curves_daily,
            fcas_lane, offer_lane, curve_lane)


def _factor_source_status_map(lanes: list[LaneRun]) -> dict:
    """{source: {status, retained}} for the JSON writer's retained-stale stamp."""
    return {
        lane.source: {"status": lane.status, "retained": lane.retained}
        for lane in lanes
        if lane is not None and lane.block is not None
    }


def apply_capacity_overrides_to_history(
    all_monthly: pd.DataFrame, all_daily: pd.DataFrame, overrides: dict[str, float]
) -> int:
    """Re-derive monthly and daily CF for the override DUIDs, in place.

    Monthly CF is generation / (capacity x hours in the month), daily CF is
    generation / (capacity x 24). Idempotent: re-deriving CF from stored
    generation and the override value yields identical numbers every run, so
    settled-history invariants hold. Returns the number of rows corrected.
    """
    from calendar import monthrange

    corrected_rows = 0
    for duid, new_cap in overrides.items():
        m_mask = all_monthly["duid"] == duid
        if m_mask.any():
            hours = all_monthly.loc[m_mask, "month"].map(
                lambda lbl: monthrange(int(lbl[:4]), int(lbl[5:]))[1] * 24
            )
            all_monthly.loc[m_mask, "capacity_factor"] = (
                all_monthly.loc[m_mask, "generation_mwh"] / (new_cap * hours)
            ).round(4)
            corrected_rows += int(m_mask.sum())
        if not all_daily.empty:
            d_mask = all_daily["duid"] == duid
            if d_mask.any():
                all_daily.loc[d_mask, "daily_capacity_factor"] = (
                    all_daily.loc[d_mask, "daily_generation_mwh"] / (new_cap * 24)
                ).round(4)
                corrected_rows += int(d_mask.sum())
    return corrected_rows


def main():
    parser = argparse.ArgumentParser(description="AEMO Generator Credit Dashboard pipeline")
    parser.add_argument("--full-refresh", action="store_true", help="Re-download all data (5 years)")
    parser.add_argument("--months-back", type=int, default=config.DEFAULT_MONTHS_BACK,
                        help="Number of months to reprocess (default: 2)")
    parser.add_argument("--metadata-only", action="store_true",
                        help="Only download metadata and generate index")
    parser.add_argument("--refresh-metadata", action="store_true",
                        help="Refresh generator metadata without forcing a full data rebuild")
    parser.add_argument("--refresh-mlf", action="store_true",
                        help="Refresh MLF tracker data without forcing a full data rebuild")
    parser.add_argument("--skip-scada", action="store_true",
                        help="Skip SCADA download (use cached aggregates only)")
    parser.add_argument("--skip-constraints", action="store_true",
                        help="Skip constraint downloads (use cached constraint aggregates only)")
    parser.add_argument("--fcas-rebuild", action="store_true",
                        help="Rebuild FCAS history from cached DISPATCHPRICE files (implies --skip-scada)")
    parser.add_argument("--no-processed-cache-snapshot", action="store_true",
                        help="Do not restore/publish compact processed cache snapshots")
    parser.add_argument("--skip-offer-factors", action="store_true",
                        help="Skip per-DUID energy offer-curve factors")
    parser.add_argument("--skip-fcas-factors", action="store_true",
                        help="Skip per-DUID FCAS participation factors (BIDPEROFFER_D download)")
    parser.add_argument("--skip-geninfo", action="store_true",
                        help="Skip the AEMO Generation Information quarterly lane "
                             "(last-known-good register snapshot retained)")
    parser.add_argument("--skip-network-outages", action="store_true",
                        help="Skip the MMSDM NETWORK_OUTAGEDETAIL monthly outage lane "
                             "(last-known-good outage snapshot retained)")
    parser.add_argument("--network-outage-months-back", type=int, default=2,
                        help="Months of outage windows to slice (default: 2 — current "
                             "plus prior month for late status changes)")
    parser.add_argument("--network-outage-backfill", type=int, default=0,
                        help="Also slice the last N months of outage history "
                             "(the MMSDM monthly route serves well before 2026_07)")
    parser.add_argument("--skip-aer-qa", action="store_true",
                        help="Skip the AER quarterly market-statistics QA cross-check "
                             "(last-known-good AER edition retained; QA only, no chart)")
    args = parser.parse_args()
    if args.fcas_rebuild:
        args.skip_scada = True

    # S3-08: run-start timestamp for the run-status manifest (recorded up front
    # so a long run's manifest reflects when the run actually started).
    _run_started_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    project_root = Path(__file__).resolve().parent.parent
    data_dir = project_root / config.DATA_DIR
    docs_data_dir = project_root / config.DOCS_DATA_DIR

    if not args.full_refresh and not args.no_processed_cache_snapshot:
        restore_processed_cache(data_dir, docs_data_dir)

    # Step 1: Generator metadata
    logger.info("=== Step 1: Generator metadata ===")
    generators = fetch_generators(
        str(data_dir), force=(args.full_refresh or args.refresh_metadata),
    )
    logger.info(f"Loaded {len(generators)} generators")

    if args.metadata_only:
        logger.info("=== Generating index (metadata only) ===")
        count = generate_all(generators)
        logger.info(f"Done. Wrote index + {count} generator files.")
        return

    # Step 2: MLF history + draft MLFs + connection points (all from MLF Tracker CSV)
    logger.info("=== Step 2: MLF data from MLF Tracker ===")
    mlf_report: dict = {}
    mlf_history, draft_mlfs, draft_fy_label, cp_map = fetch_mlf_data(
        str(data_dir), force=(args.full_refresh or args.refresh_mlf), report=mlf_report,
    )
    mlf_lane = _mlf_tracker_lane(mlf_report)
    logger.info(f"Loaded {len(mlf_history)} DUID×FY MLF records")
    if draft_mlfs:
        logger.info(f"Loaded {len(draft_mlfs)} draft MLFs for {draft_fy_label}")
    else:
        logger.info("No draft MLFs available")

    # Dated loss factors (mid-year MLF revisions). Optional: without them
    # revenue keeps the tracker's per-FY factor, and each row's
    # revenue_mlf_source says which source was used.
    loss_report: dict = {}
    try:
        loss_factor_periods = fetch_loss_factor_periods(
            str(data_dir), force=(args.full_refresh or args.refresh_mlf), report=loss_report,
        )
    except Exception as e:
        logger.warning(f"Loss-factor periods unavailable: {e}")
        loss_factor_periods = None
        loss_report["source"] = "none"
        loss_report.setdefault("errors", []).append(f"{type(e).__name__}: {e}")
    loss_lane = _loss_factor_lane(loss_report)

    generators["CONNECTION_POINT"] = generators["DUID"].map(cp_map).fillna("")
    logger.info(f"Enriched {(generators['CONNECTION_POINT'] != '').sum()} generators with connection points")
    # Aggregation also keeps predecessors of renamed/merged units (lineage);
    # publication folds them into their successor and never lists them.
    aggregation_units = with_predecessor_units(generators)

    # Step 3: Monthly SCADA + price aggregation
    aggregates_path = data_dir / "monthly_aggregates.feather"

    daily_path = data_dir / "daily_aggregates.feather"

    fcas_by_region_month = {}
    fcas_cache_path = data_dir / "fcas_aggregates.feather"

    if args.skip_scada and aggregates_path.exists():
        logger.info("=== Step 3: Loading cached aggregates (--skip-scada) ===")
        all_monthly = pd.read_feather(aggregates_path)
        all_daily = pd.read_feather(daily_path) if daily_path.exists() else pd.DataFrame()
        # Load FCAS from cache
        if fcas_cache_path.exists() and not args.fcas_rebuild:
            cached_fcas = pd.read_feather(fcas_cache_path)
            for _, row in cached_fcas.iterrows():
                key = (row["region"], row["month"])
                fcas_by_region_month[key] = {
                    k: float(v) for k, v in row.items()
                    if k not in ("region", "month") and pd.notna(v)
                }
            logger.info(f"Loaded {len(fcas_by_region_month)} region×month FCAS entries from cache")

        # Rebuild FCAS by reading DISPATCHPRICE for all historical months
        if args.fcas_rebuild:
            logger.info("=== FCAS rebuild: reading DISPATCHPRICE from cache ===")
            fcas_months_all = _months_to_process(config.HISTORY_YEARS * 12, full_refresh=False)
            for year, month in fcas_months_all:
                month_label = f"{year}-{month:02d}"
                try:
                    prices = fetch_dispatch_price_month(
                        year, month, str(data_dir), rebuild=False
                    )
                    if not prices.empty:
                        fcas_prices = aggregate_fcas_prices(prices, year, month)
                        for region, services in fcas_prices.items():
                            fcas_by_region_month[(region, month_label)] = services
                        logger.info(f"FCAS {month_label}: {len(fcas_prices)} regions")
                    else:
                        logger.debug(f"No DISPATCHPRICE cache for {month_label}, skipping")
                except Exception as e:
                    logger.warning(f"FCAS rebuild failed for {month_label}: {e}")
            # Save rebuilt cache
            if fcas_by_region_month:
                rebuild_rows = [
                    {"region": region, "month": month, **services}
                    for (region, month), services in fcas_by_region_month.items()
                ]
                pd.DataFrame(rebuild_rows).to_feather(fcas_cache_path)
                logger.info(f"Saved rebuilt FCAS cache: {len(fcas_by_region_month)} region×month entries")
    else:
        logger.info("=== Step 3: Monthly SCADA + price aggregation ===")
        months = _months_to_process(args.months_back, args.full_refresh)
        logger.info(f"Processing {len(months)} months: {months[0]} to {months[-1]}")

        # Load existing aggregates if incremental. These are the settled project
        # history; normal runs may only replace the recent mutable overlap window.
        if aggregates_path.exists() and not args.full_refresh:
            existing = pd.read_feather(aggregates_path)
            existing_before_update = existing.copy()
            logger.info(f"Loaded {len(existing)} existing aggregate rows")
        else:
            existing = pd.DataFrame()
            existing_before_update = pd.DataFrame()

        new_rows = []
        new_daily_rows = []
        fcas_by_region_month = {}  # (region, month_label) -> {service: avg_price}
        for year, month in months:
            month_label = f"{year}-{month:02d}"
            logger.info(f"--- Processing {month_label} ---")

            try:
                # Download data for this month
                scada = fetch_scada_month(year, month, str(data_dir), rebuild=args.full_refresh)
                if scada.empty:
                    logger.warning(f"No SCADA data for {month_label}, skipping")
                    continue

                prices = fetch_dispatch_price_month(year, month, str(data_dir), rebuild=args.full_refresh)
                if prices.empty:
                    logger.warning(f"No price data for {month_label}, skipping")
                    continue

                dispatchload = fetch_dispatchload_month(year, month, str(data_dir), rebuild=args.full_refresh)
                dispatchload = heal_dispatchload_gaps(
                    dispatchload, year, month, str(data_dir), rebuild=args.full_refresh,
                )

                # S3-01: INTERMITTENT_GEN_SCADA quality summaries are no longer
                # fetched here — the grid/mechanical curtailment split was
                # unsupported causal inference and has been removed. Cached
                # quality feather files remain on disk (unused by the pipeline).

                # Build MLF lookup for this month's FY
                fy_start = year if month >= 7 else year - 1
                mlf_lookup = build_mlf_lookup(mlf_history, fy_start)

                # Aggregate. Revenue uses the price each interval was settled
                # at: the 30-minute trading price before October 2021.
                settled = _settlement_prices_for(
                    year, month, prices, data_dir, rebuild=args.full_refresh,
                )
                monthly = aggregate_month(
                    scada, settled, dispatchload, aggregation_units, mlf_lookup, year, month,
                    loss_factor_periods=loss_factor_periods,
                )
                settled = None
                if not monthly.empty:
                    new_rows.append(monthly)

                # Daily aggregation for capacity factor chart
                daily = aggregate_month_daily(scada, aggregation_units, year, month)
                if not daily.empty:
                    new_daily_rows.append(daily)

                # FCAS regional prices
                fcas_prices = aggregate_fcas_prices(prices, year, month)
                for region, services in fcas_prices.items():
                    fcas_by_region_month[(region, month_label)] = services

            except Exception as e:
                logger.error(f"Failed to process {month_label}: {e}")
            finally:
                # Free large DataFrames between months to stay within
                # GitHub Actions runner memory limits (~7 GB).
                scada = prices = dispatchload = None
                gc.collect()

        # Merge new with existing
        if new_rows:
            new_df = pd.concat(new_rows, ignore_index=True)
            if not existing.empty:
                # Remove months we just reprocessed
                reprocessed_months = set(new_df["month"].unique())
                existing = existing[~existing["month"].isin(reprocessed_months)]
                all_monthly = pd.concat([existing, new_df], ignore_index=True)
            else:
                all_monthly = new_df
        elif not existing.empty:
            all_monthly = existing
        else:
            all_monthly = pd.DataFrame()

        # Sort and save
        if not all_monthly.empty:
            if not args.full_refresh:
                mutable_months = {f"{year}-{month:02d}" for year, month in months}
                _assert_protected_months_unchanged(
                    existing_before_update,
                    all_monthly,
                    mutable_months,
                    month_col="month",
                    label="Monthly aggregates",
                )
            all_monthly = all_monthly.sort_values(["duid", "month"]).reset_index(drop=True)
            all_monthly.to_feather(aggregates_path)
            logger.info(f"Saved {len(all_monthly)} aggregate rows to {aggregates_path}")

        # Daily aggregates — keep only last 12 months
        if new_daily_rows:
            new_daily = pd.concat(new_daily_rows, ignore_index=True)
            # S3-05: with interval-ending calendar days, consecutive monthly
            # fetches produce disjoint date sets — no boundary day is split
            # across months anymore, so the old max-merge of partial days is
            # gone. Guard against legacy/rerun duplicates instead: keep ONE
            # row per (duid, date). Month frames append in ascending order, so
            # a re-derived full day replaces any earlier partial copy.
            new_daily = new_daily.drop_duplicates(subset=["duid", "date"], keep="last")
            if daily_path.exists() and not args.full_refresh:
                existing_daily = pd.read_feather(daily_path)
                reprocessed_dates = set(new_daily["date"].unique())
                existing_daily = existing_daily[~existing_daily["date"].isin(reprocessed_dates)]
                all_daily = pd.concat([existing_daily, new_daily], ignore_index=True)
            else:
                all_daily = new_daily
            all_daily = trim_daily_window(all_daily)
            all_daily = all_daily.sort_values(["duid", "date"]).reset_index(drop=True)
            all_daily.to_feather(daily_path)
            logger.info(f"Saved {len(all_daily)} daily aggregate rows to {daily_path}")
        elif daily_path.exists():
            all_daily = pd.read_feather(daily_path)
        else:
            all_daily = pd.DataFrame()

        # Persist FCAS data and reload full history from cache
        if fcas_by_region_month:
            new_fcas_rows = [
                {"region": region, "month": month, **services}
                for (region, month), services in fcas_by_region_month.items()
            ]
            new_fcas = pd.DataFrame(new_fcas_rows)
            if fcas_cache_path.exists() and not args.full_refresh:
                old_fcas = pd.read_feather(fcas_cache_path)
                old_fcas_before_update = old_fcas.copy()
                reprocessed_months = set(new_fcas["month"].unique())
                old_fcas = old_fcas[~old_fcas["month"].isin(reprocessed_months)]
                merged_fcas = pd.concat([old_fcas, new_fcas], ignore_index=True)
                _assert_protected_months_unchanged(
                    old_fcas_before_update,
                    merged_fcas,
                    reprocessed_months,
                    month_col="month",
                    label="FCAS aggregates",
                )
            else:
                merged_fcas = new_fcas
            merged_fcas.to_feather(fcas_cache_path)
            # Expand fcas_by_region_month to full cached history
            fcas_by_region_month = {}
            for _, row in merged_fcas.iterrows():
                key = (row["region"], row["month"])
                fcas_by_region_month[key] = {
                    k: float(v) for k, v in row.items()
                    if k not in ("region", "month") and pd.notna(v)
                }
            logger.info(f"Saved FCAS cache: {len(fcas_by_region_month)} region×month entries")

    _log_peak_rss("step 3 (SCADA + price aggregation)")

    # Step 3b: Binding constraint aggregation
    constraint_path = data_dir / "constraint_aggregates.feather"
    all_constraints = pd.DataFrame()
    constraint_error = None
    if args.skip_constraints:
        logger.info("=== Step 3b: Loading cached constraints (--skip-constraints) ===")
        if constraint_path.exists():
            all_constraints = pd.read_feather(constraint_path)
            logger.info(f"Loaded {len(all_constraints)} cached constraint aggregate rows")
        else:
            logger.warning("No cached constraint aggregates available")
    elif not args.metadata_only:
        logger.info("=== Step 3b: Binding constraint aggregation ===")
        all_constraints, constraint_errors = _run_constraint_step(
            data_dir, cp_map,
            months_back=args.months_back, full_refresh=args.full_refresh,
        )
        constraint_error = "; ".join(constraint_errors) or None
    all_constraints, constraints_retained = _constraints_or_cached(all_constraints, constraint_path)
    if constraints_retained and not args.skip_constraints:
        logger.warning(f"No constraint data this run; keeping the cached aggregates ({len(all_constraints)} rows)")

    # Step 3b-fix: apply capacity overrides retroactively so retained history
    # (monthly + daily CF) is consistent with corrected registration.
    if not all_monthly.empty and config.CAPACITY_OVERRIDES:
        corrected_rows = apply_capacity_overrides_to_history(
            all_monthly, all_daily, config.CAPACITY_OVERRIDES
        )
        if corrected_rows:
            logger.info(
                "Capacity overrides applied retroactively to %d aggregate rows",
                corrected_rows,
            )
            # Persist the corrected feathers: this block runs AFTER the Step-3
            # saves, so without re-saving, the on-disk history (which the
            # bounds tests and the processed cache read) keeps stale CF values
            # and the daily-CF bounds test fails on corrected units.
            all_monthly.to_feather(aggregates_path)
            if not all_daily.empty:
                all_daily.to_feather(daily_path)

    # Step 3c: Capacity factor audit
    if not all_monthly.empty:
        logger.info("=== Step 3c: Capacity factor audit ===")
        cf_candidates = audit_capacity_factors(all_monthly, generators)
        log_audit_results(cf_candidates)

    # Step 3d: Market-level credit-risk factors (daily spreads per region).
    # Uses the raw price cache for every month it holds, so history accumulates
    # even though the raw cache is pruned after 120 days.
    logger.info("=== Step 3d: Market spread factors ===")
    market_factors = pd.DataFrame()
    market_quarterly = pd.DataFrame()
    market_months: list[tuple[int, int]] = []
    market_error = None
    try:
        available_price_months = []
        for mdir in sorted((data_dir / "nemosis_cache").glob(
                "PUBLIC_ARCHIVE#DISPATCHPRICE#FILE01#*.parquet")):
            stem = mdir.name.split("#")[-1]
            available_price_months.append((int(stem[:4]), int(stem[4:6])))
        # Months whose accumulated factors predate a column (avg_price) are
        # re-fetched once so the AER price check has history to compare.
        backfill = [
            ym for ym in months_needing_backfill(str(data_dir))
            if ym not in available_price_months
        ]
        if backfill:
            logger.info("Market factors: backfilling %d month(s) lacking avg_price", len(backfill))
        market_months = sorted(set(available_price_months) | set(backfill))
        market_factors = build_market_factors(str(data_dir), market_months)
        market_quarterly = build_quarterly_summary(market_factors)
        check_qed_divergence(market_quarterly)
    except Exception as e:
        # S3-08: publish_market_json refuses empty factors (line 56) so the
        # published market_daily.json is left untouched on failure — but the
        # failure is recorded for the operator channel, never hidden.
        logger.error("Market factor computation failed: %s", e)
        market_error = str(e)
        market_quarterly = pd.DataFrame()
    market_lane = _market_lane(market_factors, market_months, all_daily, market_error)

    # Step 3e/3e2/3e3: Per-DUID optional-source factor facts.
    # S3-12: the month-outer driver fetches BIDPEROFFER_D + BIDDAYOFFER_D once
    # per (table, month) and derives the FCAS participation factors, energy
    # offer-curve factors, monthly offer curves and the bounded daily stacks
    # from the same resident frames (1+1 compiler calls per month, was 4+3).
    # S3-08: each lane still records its run state and retains the
    # last-known-good factor history from its cache when the source fails or
    # delivers nothing new — a failure may never erase populated panels from
    # the published generator docs. The factor-block continuity guard (Step
    # 3g) rejects the publish outright when a populated block would still
    # vanish, and the machine-readable run-status manifest (written at the
    # end) carries each lane's success/coverage/as-of/error state to the
    # operator channel.
    factor_months = _months_to_process(args.months_back, args.full_refresh)
    logger.info(
        "=== Steps 3e/3e2/3e3: FCAS + offer factors and offer curves "
        "(%d month(s), one fetch per table/month) ===", len(factor_months),
    )
    load_daily_frames: list[pd.DataFrame] = []
    (fcas_factors, offer_factors, offer_curves, offer_curves_daily,
     fcas_lane, offer_lane, curve_lane) = _run_optional_factor_lanes(
        data_dir, factor_months,
        skip_fcas_factors=args.skip_fcas_factors,
        skip_offer_factors=args.skip_offer_factors,
        full_refresh=args.full_refresh,
        load_daily_out=load_daily_frames,
    )
    _log_peak_rss("steps 3e/3e2/3e3 (FCAS + offer factors, offer curves)")
    if offer_curves_daily is not None and not offer_curves_daily.empty:
        # Daily stacks are an explicitly BOUNDED latest-window cache
        # (S3-07): recomputed each run for the processed window only,
        # never accumulated into five years of per-day history, and never
        # part of the durable processed-cache snapshot. The published
        # docs/data/offer_curves/{DUID}.json day files are rewritten from
        # this window each run through the semantic-diff publish gate
        # (S3-12: unchanged stacks leave the file — and its updated date —
        # untouched). On a failed lane the old day files are left untouched
        # (last-known-good) and the manifest records the lane as degraded —
        # they are never rewritten from stale frames.
        offer_curves_daily.to_feather(data_dir / OFFER_CURVES_DAILY_CACHE)
        # Batteries' charging-side day stacks ride in the same files as
        # ``load_days``, bounded the same way.
        load_daily = (
            bound_published_curves(
                pd.concat(load_daily_frames, ignore_index=True),
                generators["DUID"], config.OFFER_CURVE_WINDOW_MONTHS,
            ) if load_daily_frames else None
        )
        write_offer_curve_files(
            bound_published_curves(offer_curves_daily, generators["DUID"], config.OFFER_CURVE_WINDOW_MONTHS),
            str(docs_data_dir),
            load_curves=load_daily,
        )

    factor_lanes = [
        fcas_lane, offer_lane, curve_lane,
    ]

    # Step 3h: AEMO Generation Information (quarterly project register).
    # Fetch the current edition, diff Commitment Status against the stored
    # edition (new commitments / de-commitments / announced withdrawals) and
    # publish docs/data/gen_info.json. Cheap when nothing was republished (the
    # rev/size check skips the download) and never fatal: a blocked AEMO
    # endpoint degrades the lane and retains the last-known-good snapshot, so
    # published gen_info blocks never vanish from an otherwise-good run.
    logger.info("=== Step 3h: AEMO Generation Information (quarterly) ===")
    geninfo_lane = LaneRun(source="geninfo", block="gen_info")
    gen_info_rows = pd.DataFrame()
    gen_info_events: dict = {}
    geninfo_snapshot_path = data_dir / "geninfo" / "geninfo_snapshot.feather"
    if args.skip_geninfo:
        gen_info_rows = _skip_lane_retained(
            geninfo_lane, geninfo_snapshot_path, "explicit --skip-geninfo",
        )
    else:
        try:
            gi_result = run_geninfo_lane(
                data_dir, docs_data_dir, force=args.full_refresh,
            )
            gen_info_rows = gi_result.snapshot
            gen_info_events = gi_result.events_by_duid or {}
            geninfo_lane.status = gi_result.status
            geninfo_lane.retained = gi_result.retained
            geninfo_lane.error = gi_result.error
            geninfo_lane.note = gi_result.note
            if not gen_info_rows.empty:
                geninfo_lane.attempted_months = 1
                geninfo_lane.months_with_data = 1
        except Exception as e:  # defensive: the lane itself reports degradation
            logger.error("GenInfo lane failed: %s", e)
            retained = read_last_good(geninfo_snapshot_path)
            geninfo_lane.error = str(e)
            if not retained.empty:
                gen_info_rows = retained
                geninfo_lane.status = STATUS_DEGRADED
                geninfo_lane.retained = True
            else:
                geninfo_lane.status = STATUS_ERROR
        geninfo_lane.frame = gen_info_rows
    factor_lanes.append(geninfo_lane)

    # Step 3i: AEMO MMSDM Network Outages (monthly, full-history archive).
    # The monthly NETWORK_OUTAGEDETAIL file is a ~23 MB zip holding a ~205 MB
    # full-history CSV (2002→present); the lane streams it, slices the windows
    # overlapping the processed months, joins region/voltage from
    # NETWORK_RATING / NETWORK_EQUIPMENTDETAIL / NETWORK_SUBSTATIONDETAIL and
    # deletes the raw archive immediately (parse-and-slice). Published as
    # docs/data/network_outages.json (regional outage-days by voltage class).
    # Never fatal: a failed fetch retains the last-known-good snapshot and the
    # lane's state lands in the run manifest.
    logger.info("=== Step 3i: AEMO network outages (monthly) ===")
    network_lane = LaneRun(source="network_outages")
    network_facts = pd.DataFrame()
    network_snapshot_path = data_dir / "network_outages" / "network_outage_snapshot.feather"
    if args.skip_network_outages:
        network_facts = _skip_lane_retained(
            network_lane, network_snapshot_path, "explicit --skip-network-outages",
        )
    else:
        try:
            no_result = run_network_outages_lane(
                data_dir, docs_data_dir,
                months_back=args.network_outage_months_back,
                backfill=args.network_outage_backfill,
                force=args.full_refresh,
            )
            network_facts = no_result.frame
            network_lane.status = no_result.status
            network_lane.retained = no_result.retained
            network_lane.error = no_result.error
            network_lane.note = no_result.note
            if not network_facts.empty:
                network_lane.attempted_months = max(
                    1, args.network_outage_months_back or 1,
                )
                network_lane.months_with_data = int(
                    network_facts["month"].nunique()
                ) if "month" in network_facts.columns else 0
        except Exception as e:  # defensive: the lane itself reports degradation
            logger.error("Network outage lane failed: %s", e)
            retained = read_last_good(network_snapshot_path)
            network_lane.error = str(e)
            if not retained.empty:
                network_facts = retained
                network_lane.status = STATUS_DEGRADED
                network_lane.retained = True
            else:
                network_lane.status = STATUS_ERROR
        network_lane.frame = network_facts
    factor_lanes.append(network_lane)

    # Step 3f: Freshness guards — fail BEFORE publishing stale data.
    # The daily commit is not a freshness signal: the pipeline re-processes the
    # most recent archive months, so a total download failure still "succeeds".
    logger.info("=== Step 3f: Freshness guards ===")
    monthly_age_days = check_monthly_freshness(all_monthly)
    daily_age_days = check_daily_freshness(all_daily)

    # Step 3g: Factor-block continuity guard — reject publication when a
    # populated factor metric would vanish without a documented reason.
    # Core freshness passing must not hide a degraded optional source.
    logger.info("=== Step 3g: Factor-block continuity guard ===")
    gen_dir = docs_data_dir / "generators"
    violations = check_factor_block_continuity(
        gen_dir, {lane.source: lane for lane in factor_lanes},
    )
    if violations:
        raise RuntimeError(
            "S3-08 factor-block continuity guard: refusing to publish — "
            + " | ".join(violations)
        )

    # Step 4: Generate JSON output
    logger.info("=== Step 4: Generating JSON output ===")
    monthly_agg = merge_lineage_monthly(all_monthly, generators) if not all_monthly.empty else None
    daily_agg = merge_lineage_daily(all_daily, generators) if not all_daily.empty else None
    constraint_agg = all_constraints if not all_constraints.empty else None
    output_report: dict = {}
    count = generate_all(generators, monthly_agg, mlf_history,
                         draft_mlfs=draft_mlfs, draft_fy_label=draft_fy_label,
                         fcas_data=fcas_by_region_month if fcas_by_region_month else None,
                         daily_aggregates=daily_agg,
                         constraint_data=constraint_agg,
                         fcas_factors=fcas_factors if not fcas_factors.empty else None,
                         offer_factors=offer_factors if not offer_factors.empty else None,
                         offer_curves=offer_curves if offer_curves is not None and not offer_curves.empty else None,
                         gen_info=gen_info_rows if not gen_info_rows.empty else None,
                         gen_info_events=gen_info_events or None,
                         factor_source_status=_factor_source_status_map(factor_lanes),
                         report=output_report)
    publish_market_json(
        market_factors, market_quarterly, str(docs_data_dir),
        qed_benchmarks=QED_NEM_SPREAD_AUD_MWH,
    )

    # Step 4b: AER quarterly market-statistics QA cross-check (QA ONLY).
    # Runs AFTER publish_market_json so it compares the AER edition against the
    # market_quarterly.json just written, not last run's copy. Findings land in
    # docs/data/aer_qa.json and in this lane's manifest record — there is
    # deliberately no dashboard panel or chart for it (owner decision
    # 2026-09-19: QA process, not a chart). Warn-band findings never fail the
    # run; a failed fetch retains the last-known-good edition from data/aer_qa/
    # and reports the lane degraded so the operator channel sees it.
    logger.info("=== Step 4b: AER quarterly market-statistics QA (QA only) ===")
    aer_lane = LaneRun(source="aer_qa")
    if args.skip_aer_qa:
        aer_lane.status = STATUS_SKIPPED
        aer_lane.note = "explicit --skip-aer-qa"
    else:
        try:
            aer_result = run_aer_qa_lane(data_dir, docs_data_dir)
            aer_lane.status = aer_result.status
            aer_lane.retained = aer_result.retained
            aer_lane.error = aer_result.error
            aer_lane.note = aer_result.note
            if aer_result.edition_quarter:
                # Edition-keyed frame: LaneRun.asof_month() reports the AER
                # edition the checks ran against (same YYYYQn shape as the
                # quarter labels in market_quarterly.json).
                aer_lane.frame = pd.DataFrame({"edition": [aer_result.edition_quarter]})
                aer_lane.attempted_months = 1
                aer_lane.months_with_data = 1
        except Exception as e:  # defensive: the lane itself reports degradation
            logger.error("AER QA lane failed: %s", e)
            aer_lane.status = STATUS_ERROR
            aer_lane.error = str(e)
    factor_lanes.append(aer_lane)

    if not args.no_processed_cache_snapshot:
        publish_processed_cache(data_dir, docs_data_dir)

    # Step 5: Machine-readable run-status manifest for the operator channel.
    # Written only when the publish actually happened (any guard failure above
    # raised and aborted the run before this point). Committed with the rest of
    # docs/data on the NAS; the Mac-side staleness check surfaces degraded or
    # errored lanes as alerts.
    constraint_lane = _constraint_lane(
        all_constraints, all_monthly,
        skipped=bool(args.skip_constraints), error=constraint_error,
        retained=constraints_retained and not args.skip_constraints,
        reference_dir=data_dir,
    )
    all_lanes = factor_lanes + [market_lane, constraint_lane, mlf_lane, loss_lane]
    manifest = build_manifest(
        {lane.source: lane for lane in all_lanes if lane is not None},
        mode="full_refresh" if args.full_refresh else "incremental",
        months_back=None if args.full_refresh else args.months_back,
        guards={
            "monthly_freshness": "pass", "daily_freshness": "pass",
            "monthly_age_days": monthly_age_days, "daily_age_days": daily_age_days,
        },
        outputs={
            "generator_files": int(count),
            "processed_cache_snapshot": not args.no_processed_cache_snapshot,
            # Newest month of the monthly figures: the page's "Data to <month>" line.
            "data_through_month": (
                str(all_monthly["month"].dropna().astype(str).max()) if not all_monthly.empty else None
            ),
            # The page asks for peers.json only when this run wrote (or kept identical) its ranks;
            # a file an earlier run left behind is not this run's.
            "peers_file": bool(output_report.get("peers_file")),
            # The peer rules this run applied: once a run of the current rules has happened, the
            # published peers.json must be theirs (src/peers.py published_check).
            "peers_rule_version": PEERS_RULE_VERSION,
        },
        started_utc=_run_started_utc,
    )
    write_run_manifest(manifest, docs_data_dir)
    logger.info("Done. Wrote index + %d generator files.", count)
    _log_peak_rss("the whole run")

    # S1-1 (audit 2026-10-07): a constraints run whose constraint data is not
    # ok used to exit 0, so its lane read green while the published data was
    # five months old. The manifest above already records why; now the run
    # fails too. Lanes that pass --skip-constraints are never affected.
    failure = _constraint_run_failure(constraint_lane, skip_constraints=bool(args.skip_constraints))
    if failure:
        logger.error(failure)
        raise SystemExit(failure)


if __name__ == "__main__":
    main()
