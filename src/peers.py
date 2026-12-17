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
* Peers: the other counted units of the same fuel in the same region; when
  there are fewer than MIN_PEERS, the same fuel across the NEM. Fewer than
  MIN_PEERS there too: no percentile.
* Percentile: the share of peers below the unit, ties counted half.
  Generation is the window total, revenue is per registered MW (the total
  mostly measures size), capacity factor is the mean of the monthly values
  (the KPI's definition), MLF is the latest final factor, compared only
  among units whose latest final is for the same year.
* median_cf: the peers' median capacity factor, the chart's reference line.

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


def _num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v


def _month_shift(month: str, delta: int) -> str:
    y, m = int(month[:4]), int(month[5:7])
    i = y * 12 + (m - 1) + delta
    return f"{i // 12:04d}-{i % 12 + 1:02d}"


def _window(end: str) -> list[str]:
    return [_month_shift(end, k - WINDOW_MONTHS + 1) for k in range(WINDOW_MONTHS)]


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
        "generation": sum(gen),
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
    for d in units:
        s = _unit_stats(d, window)
        if s is not None:
            counted[d["duid"]] = (d, s)
    fys = Counter(s["mlf_fy"] for _, s in counted.values() if "mlf_fy" in s)
    mlf_fy = max(fys.items(), key=lambda kv: (kv[1], kv[0]))[0] if fys else None

    groups: dict[tuple[str, str], list[str]] = {}
    for duid, (d, _) in counted.items():
        fuel = d.get("fuel_category") or ""
        groups.setdefault((d.get("region") or "", fuel), []).append(duid)
        groups.setdefault(("NEM", fuel), []).append(duid)

    out_units = {}
    for duid, (d, s) in counted.items():
        fuel = d.get("fuel_category") or ""
        scope = d.get("region") or ""
        peers = [p for p in groups.get((scope, fuel), []) if p != duid]
        if len(peers) < MIN_PEERS:
            scope = "NEM"
            peers = [p for p in groups.get((scope, fuel), []) if p != duid]
        if len(peers) < MIN_PEERS:
            continue
        ps = [counted[p][1] for p in peers]
        entry = {
            "fuel": fuel,
            "scope": scope,
            "n": len(peers),
            "median_cf": round(median(p["capacity_factor"] for p in ps), 4),
            "pct": {k: _percentile(s[k], [p[k] for p in ps])
                    for k in ("generation", "revenue_per_mw", "capacity_factor")},
        }
        if mlf_fy and s.get("mlf_fy") == mlf_fy:
            mlf_peers = [p["mlf"] for p in ps if p.get("mlf_fy") == mlf_fy]
            if len(mlf_peers) >= MIN_PEERS:
                entry["pct"]["mlf"] = _percentile(s["mlf"], mlf_peers)
                entry["n_mlf"] = len(mlf_peers)
        out_units[duid] = entry

    return {
        "scope": "peer_percentiles",
        "window": {"start": window[0], "end": window[-1], "months": WINDOW_MONTHS},
        "mlf_fy": mlf_fy,
        "min_peers": MIN_PEERS,
        "basis": (
            "Units of the same fuel in the same region, or across the NEM when the region has "
            f"fewer than {MIN_PEERS} others; only units with all {WINDOW_MONTHS} months of "
            "generation, capacity factor and revenue published in the window. Generation is the "
            "window total, revenue is per registered MW, capacity factor is the mean of the "
            "monthly values, MLF is the latest final factor."
        ),
        "units_total": len(units),
        "units_counted": len(counted),
        "units": out_units,
    }


def write_peers(gen_dir: str | Path, docs_dir: str | Path, market: str = "NEM") -> Path | None:
    """Build peers.json from this market's published unit files (semantic-diff gated)."""
    from .semantic_publish import write_json_if_facts_changed

    docs = []
    for path in sorted(Path(gen_dir).glob("*.json")):
        try:
            doc = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(doc, dict) and doc.get("market", "NEM") == market:
            docs.append(doc)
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
