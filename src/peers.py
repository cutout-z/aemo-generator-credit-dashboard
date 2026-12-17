"""Peer percentiles for the KPI row (finding credit-20261217-50).

A unit's figures said nothing about whether they were good for its kind of
plant: the capacity factor chart drew a fixed 25% line for every fuel, and
the KPI row had no comparison at all. This module reads the published unit
files once per run and writes docs/data/peers.json, so the page needs one
small fetch rather than one per unit.

Basis, also written into the file so the page can say it:

* Window: the 12 months ending at the month most units' files end at.
* A unit counts only with all 12 months of generation, capacity factor and
  revenue published, and a registered capacity. A unit that started, stopped
  or lost telemetry inside the window is left out, not compared on fewer
  months.
* Ramp-up: a unit counts only once its first month of output is at least
  RAMP_MONTHS before the window starts, and while no Gen Info unit of it is
  listed as anything but In Service or Announced Withdrawal. A unit still
  commissioning runs part-loaded, so it would rank low and pull its peers'
  median down (GOESF1, first output Nov 2025, would have sat in the window).
* Group: plant of one kind, by AEMO's Generation Information technology,
  split by its detail where one fuel holds plant that runs differently: coal,
  open-cycle gas, combined-cycle gas, gas steam turbine, dam, pumped and
  run-of-river hydro, solar, wind, battery. "Fossil" alone put coal units
  among gas peakers (LYA2, 2nd lowest of 10 VIC coal units by capacity
  factor, read 73rd percentile, and VIC coal charts drew a 0.3% median). The Gen Info type must agree with the
  Registration List fuel. Solar, wind and battery units without a Gen Info
  block fall back to the fuel; anything else of unknown or mixed type (a
  Gen Info "Other", landfill gas listed as a gas turbine, two technologies
  on one DUID, gas or hydro before the detail is published) gets no group:
  no rank, no peer line, and is nobody's peer. One mix is one kind of plant:
  gas turbines and the steam turbine of a combined cycle listed as separate
  Gen Info units of one DUID (CPSA: CCGT, CCGT, Steam Turbine) are combined-cycle
  gas.
* A group with too few counted units ranks nobody. With Gen Info's detail
  published, gas steam turbine counts 5 units across the NEM, so none has the
  5 others a rank needs; the file names such groups (groups_unranked).
* Peers: the other counted units of the same group in the same region; when
  there are fewer than MIN_PEERS, the same group across the NEM. Fewer than
  MIN_PEERS there too: no percentile.
* Percentile: the share of peers below the unit, ties counted half.
  Revenue is per registered MW (the total mostly measures size), capacity
  factor is the mean of the monthly values (the KPI's definition), MLF is
  the latest final factor, compared only among units whose latest final is
  for the same year. Generation is not ranked: within a group its rank
  tracked unit size (rank correlation 0.92 to 0.97 with capacity).
* median_cf: the peers' median capacity factor, the chart's reference line.
* capacity_ratio: registered over Gen Info capacity, published only when
  they differ by 20% or more, because the per-MW and capacity factor ranks
  divide by the registered figure. The registered figure is CAPACITY_MW, which
  already carries the dashboard's capacity corrections (config.CAPACITY_OVERRIDES,
  marked capacity_override on the unit file), so a corrected unit is ranked on
  its corrected MW.
* rule_version: bumped whenever a rule above changes what the file holds, so a
  check of the published file against this code compares like with like.
* No Gen Info, no file: without the register coal, gas and hydro have no group
  and a commissioning unit cannot be told from a settled one, so write_peers
  writes nothing when no unit file carries a Gen Info block.

Stations and portfolios get no percentile: their members are already units.
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

logger = logging.getLogger(__name__)

ARTIFACT_FILENAME = "peers.json"
MIN_PEERS = 5
WINDOW_MONTHS = 12
RAMP_MONTHS = 12
CAPACITY_GAP = 1.2
SETTLED_STATUSES = frozenset({"In Service", "Announced Withdrawal"})
# Bump when a rule changes what peers.json holds (groups, counting, ranks). tests/test_outputs.py
# compares the published file with this code's output only when the versions agree, and fails when
# the last run (run_status.json outputs.peers_rule_version) was this version but the file is not.
RULE_VERSION = 2

# Gen Info (Technology Type, Technology Detail) -> (the Registration List fuel it must agree with,
# the group's name). A None detail matches any detail.
TECH_GROUPS = {
    ("Coal", None): ("Fossil", "coal"),
    ("Gas Turbine", "OCGT"): ("Fossil", "open-cycle gas"),
    ("Gas Turbine", "CCGT"): ("Fossil", "combined-cycle gas"),
    ("Gas Turbine", "Steam Turbine"): ("Fossil", "gas steam turbine"),
    ("Hydro", "Dam"): ("Hydro", "dam hydro"),
    ("Hydro", "Pumped Hydro"): ("Hydro", "pumped hydro"),
    ("Hydro", "Run of River"): ("Hydro", "run-of-river hydro"),
    ("Solar PV", None): ("Solar", "solar"),
    ("Wind", None): ("Wind", "wind"),
    ("Battery Storage", None): ("Battery", "battery"),
}
# Several Gen Info units on one DUID that make one kind of plant: a combined cycle's gas turbines
# and its steam turbine (CPSA lists CCGT, CCGT and Steam Turbine).
MIXED_KINDS = {
    frozenset({("Gas Turbine", "CCGT"), ("Gas Turbine", "Steam Turbine")}): ("Gas Turbine", "CCGT"),
}
# A unit with no Gen Info block: only these fuels name one kind of plant.
FUEL_GROUPS = {"Solar": "solar", "Wind": "wind", "Battery": "battery"}


def _num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v


def _month_shift(month: str, delta: int) -> str:
    y, m = int(month[:4]), int(month[5:7])
    i = y * 12 + (m - 1) + delta
    return f"{i // 12:04d}-{i % 12 + 1:02d}"


def _window(end: str) -> list[str]:
    return [_month_shift(end, k - WINDOW_MONTHS + 1) for k in range(WINDOW_MONTHS)]


def _gen_info_units(doc: dict) -> list[dict]:
    units = (doc.get("gen_info") or {}).get("units") or []
    return [u for u in units if isinstance(u, dict)]


def peer_group(doc: dict) -> str | None:
    """The unit's peer group name, or None when its kind of plant is unknown or mixed."""
    fuel = doc.get("fuel_category")
    units = _gen_info_units(doc)
    if not units:
        return FUEL_GROUPS.get(fuel)
    kinds = {(u.get("technology"), u.get("technology_detail")) for u in units}
    if len(kinds) != 1:
        kind = MIXED_KINDS.get(frozenset(kinds))
        if kind is None:
            return None
        kinds = {kind}
    tech, detail = kinds.pop()
    hit = TECH_GROUPS.get((tech, detail)) or TECH_GROUPS.get((tech, None))
    if hit is None or hit[0] != fuel:
        return None
    return hit[1]


def first_output_month(doc: dict) -> str | None:
    m = doc.get("monthly") or {}
    gen = m.get("generation_mwh") or []
    for mo, g in zip(m.get("months") or [], gen):
        if _num(g) and g > 0:
            return mo
    return None


def ramping(doc: dict, window_start: str) -> bool:
    """True while the unit is commissioning: output for less than RAMP_MONTHS before the window,
    or a Gen Info unit listed as anything but In Service or Announced Withdrawal."""
    first = first_output_month(doc)
    if first is None or first > _month_shift(window_start, -RAMP_MONTHS):
        return True
    return any(u.get("commitment_status") not in SETTLED_STATUSES for u in _gen_info_units(doc))


def capacity_ratio(doc: dict) -> float | None:
    """Registered over Gen Info capacity when they differ by CAPACITY_GAP or more, else None."""
    reg = doc.get("capacity_mw")
    gi = sum(u["capacity_mw"] for u in _gen_info_units(doc) if _num(u.get("capacity_mw")))
    if not _num(reg) or reg <= 0 or gi <= 0:
        return None
    ratio = reg / gi
    return round(ratio, 2) if ratio >= CAPACITY_GAP or ratio <= 1 / CAPACITY_GAP else None


def _unit_stats(doc: dict, window: list[str]) -> dict | None:
    """The unit's window figures, or None when any month or the capacity is missing."""
    m = doc.get("monthly") or {}
    months = m.get("months") or []
    idx = {mo: i for i, mo in enumerate(months)}
    if any(mo not in idx for mo in window):
        return None
    cap = doc.get("capacity_mw")
    if not _num(cap) or cap <= 0:
        return None

    def col(key):
        arr = m.get(key) or []
        return [arr[idx[mo]] if idx[mo] < len(arr) else None for mo in window]

    gen, cf = col("generation_mwh"), col("capacity_factor")
    rev_mlf, rev_dlf = col("revenue_aud"), col("revenue_loss_adjusted_aud")
    # The KPI's revenue basis: MLF x DLF where published, else MLF only.
    rev = [d if _num(d) else r for d, r in zip(rev_dlf, rev_mlf)]
    if not all(_num(v) for v in gen + cf + rev):
        return None
    stats = {
        "revenue_per_mw": sum(rev) / cap,
        "capacity_factor": sum(cf) / len(cf),
    }
    mlf = doc.get("mlf") or {}
    years, values = mlf.get("years") or [], mlf.get("values") or []
    if years and values and _num(values[-1]):
        stats["mlf_fy"] = years[-1]
        stats["mlf"] = values[-1]
    return stats


def _percentile(value: float, others: list[float]) -> int:
    below = sum(1 for o in others if o < value)
    ties = sum(1 for o in others if o == value)
    return round(100 * (below + 0.5 * ties) / len(others))


def build_peers(docs: list[dict]) -> dict | None:
    """Peer percentiles for every counted unit among the published unit files in docs."""
    units = [d for d in docs if d.get("duid") and not d.get("type")
             and (d.get("monthly") or {}).get("months")]
    if not units:
        return None
    ends = Counter(d["monthly"]["months"][-1] for d in units)
    # The month most files end at; on a tie, the later one.
    top = max(ends.values())
    window = _window(max(mo for mo, c in ends.items() if c == top))

    counted = {}
    left_out = Counter()
    for d in units:
        s = _unit_stats(d, window)
        if s is None:
            left_out["incomplete_window"] += 1
        elif ramping(d, window[0]):
            left_out["ramp_up"] += 1
        elif peer_group(d) is None:
            left_out["unknown_type"] += 1
        else:
            counted[d["duid"]] = (d, s)
    fys = Counter(s["mlf_fy"] for _, s in counted.values() if "mlf_fy" in s)
    mlf_fy = max(fys.items(), key=lambda kv: (kv[1], kv[0]))[0] if fys else None

    groups: dict[tuple[str, str], list[str]] = {}
    for duid, (d, _) in counted.items():
        group = peer_group(d)
        groups.setdefault((d.get("region") or "", group), []).append(duid)
        groups.setdefault(("NEM", group), []).append(duid)

    out_units = {}
    for duid, (d, s) in counted.items():
        group = peer_group(d)
        scope = d.get("region") or ""
        peers = [p for p in groups.get((scope, group), []) if p != duid]
        if len(peers) < MIN_PEERS:
            scope = "NEM"
            peers = [p for p in groups.get((scope, group), []) if p != duid]
        if len(peers) < MIN_PEERS:
            left_out["too_few_peers"] += 1
            continue
        ps = [counted[p][1] for p in peers]
        entry = {
            "fuel": d.get("fuel_category") or "",
            "group": group,
            "scope": scope,
            "n": len(peers),
            "median_cf": round(median(p["capacity_factor"] for p in ps), 4),
            "pct": {k: _percentile(s[k], [p[k] for p in ps])
                    for k in ("revenue_per_mw", "capacity_factor")},
        }
        ratio = capacity_ratio(d)
        if ratio is not None:
            entry["capacity_ratio"] = ratio
        if mlf_fy and s.get("mlf_fy") == mlf_fy:
            mlf_peers = [p["mlf"] for p in ps if p.get("mlf_fy") == mlf_fy]
            if len(mlf_peers) >= MIN_PEERS:
                entry["pct"]["mlf"] = _percentile(s["mlf"], mlf_peers)
                entry["n_mlf"] = len(mlf_peers)
        out_units[duid] = entry

    # Groups with counted units but no rank: each unit has fewer than MIN_PEERS others NEM-wide.
    ranked_groups = {u["group"] for u in out_units.values()}
    unranked = {g: len(duids) for (scope, g), duids in sorted(groups.items())
                if scope == "NEM" and g not in ranked_groups}
    too_few = "".join(
        f" {g[0].upper() + g[1:]} counts {n} unit{'s' if n != 1 else ''} NEM-wide, fewer than "
        f"{MIN_PEERS} others each, so none is ranked."
        for g, n in unranked.items()
    )

    return {
        "scope": "peer_percentiles",
        "rule_version": RULE_VERSION,
        "window": {"start": window[0], "end": window[-1], "months": WINDOW_MONTHS},
        "mlf_fy": mlf_fy,
        "min_peers": MIN_PEERS,
        "ramp_months": RAMP_MONTHS,
        "basis": (
            "Units of the same kind of plant (AEMO Generation Information technology, split into "
            "coal, open-cycle gas, combined-cycle gas, gas steam turbine, dam, pumped and "
            "run-of-river hydro, solar, wind and battery) in the same region, or across the NEM "
            f"when the region has fewer than {MIN_PEERS} others; only units with all "
            f"{WINDOW_MONTHS} months of generation, capacity factor and revenue published in the "
            f"window, with output for at least {RAMP_MONTHS} months before it and no Gen Info unit "
            "still commissioning. Revenue is per registered MW, capacity factor is the mean of "
            "the monthly values, MLF is the latest final factor. A combined cycle whose gas and "
            "steam turbines Gen Info lists as separate units of one DUID counts as combined-cycle "
            "gas." + too_few
        ),
        "groups_unranked": unranked,
        "units_total": len(units),
        "units_counted": len(counted),
        "left_out": dict(sorted(left_out.items())),
        "units": out_units,
    }


def published_check(published: dict, last_run_outputs: dict | None) -> str:
    """How to check a published peers.json against this code's rebuild of the same unit files.

    "compare": the file was built by these rules, so it must equal the rebuild. "earlier_rules": an
    earlier rule version built it and no run of this version has happened since (a rule change on
    its way to the lane), so equality would block the change forever. "stale": the last run was
    this version (run_status.json outputs.peers_rule_version) yet the file is not, so the run did
    not write what the page reads.
    """
    if published.get("rule_version", 1) == RULE_VERSION:
        return "compare"
    if (last_run_outputs or {}).get("peers_rule_version") == RULE_VERSION:
        return "stale"
    return "earlier_rules"


def write_peers(gen_dir: str | Path, docs_dir: str | Path, market: str = "NEM") -> Path | None:
    """Build peers.json from this market's published unit files (semantic-diff gated).

    Returns the file's path when it holds this run's ranks (written, or already identical), None
    when there is nothing to rank; then any older peers.json is left as it was and the run's
    manifest must not point the page at it.
    """
    from .semantic_publish import write_json_if_facts_changed

    docs = []
    for path in sorted(Path(gen_dir).glob("*.json")):
        try:
            doc = json.loads(path.read_text())
        except (OSError, ValueError) as exc:
            logger.warning("Peers: skipped unreadable %s (%s)", path.name, exc)
            continue
        if isinstance(doc, dict) and doc.get("market", "NEM") == market:
            docs.append(doc)
    units = [d for d in docs if d.get("duid") and not d.get("type")]
    if units and not any(_gen_info_units(d) for d in units):
        # Without the register coal, gas and hydro have no group and commissioning units read as
        # settled: ranks built so would be wrong, not just fewer.
        logger.warning("No unit file carries Gen Info; %s not written (left as it was)", ARTIFACT_FILENAME)
        return None
    payload = build_peers(docs)
    if not payload or not payload["units"]:
        logger.warning("No peer percentiles to publish; %s left as it was", ARTIFACT_FILENAME)
        return None
    payload["updated_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out_path = Path(docs_dir) / ARTIFACT_FILENAME
    if write_json_if_facts_changed(out_path, payload, stamp_keys=("updated_utc",)):
        logger.info("Wrote %s (%d of %d units ranked, window %s to %s)", out_path,
                    len(payload["units"]), payload["units_total"],
                    payload["window"]["start"], payload["window"]["end"])
    return out_path
