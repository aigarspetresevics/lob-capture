import gzip, json, math, statistics as stats
from pathlib import Path
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple, Union

# ---------- Result containers ------------------------------------------------
@dataclass
class DepthCheckResult:
    snap_id: int
    need_id: int
    bracket_idx: int
    bracket_U: int
    bracket_u: int
    bracket_ok: bool
    pre_snapshot_depths: int
    bad_presnapshot_depths: int

@dataclass
class ContinuityResult:
    applied_events: int
    ignored_old: int
    gaps: int
    first_gap_at: Optional[int]
    last_update_id: int

@dataclass
class BookSanity:
    n_steps: int
    crossed_count: int
    best_bid: float
    best_ask: float
    spread: float

@dataclass
class LatencyStats:
    samples: int
    mean_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    min_ms: float
    max_ms: float

# ---------- IO ---------------------------------------------------------------
def load_raw_records(path: Path) -> List[Dict[str, Any]]:
    recs: List[Dict[str, Any]] = []
    with gzip.open(path, "rt") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            recs.append(json.loads(line))
    return recs

def find_snapshots(recs: List[Dict[str, Any]]) -> List[int]:
    return [i for i, r in enumerate(recs) if r["type"] == "snapshot"]

# ---------- Bracket ----------------------------------------------------------
def check_bracket_from_idx(recs: List[Dict[str, Any]], snap_idx: int) -> DepthCheckResult:
    snap_rec = recs[snap_idx]
    snap_id = snap_rec["data"]["lastUpdateId"]
    need_id = snap_id + 1

    pre_snapshot_depths = 0
    bad_presnapshot = 0
    bracket_idx = None
    bracket_U = bracket_u = None

    for i in range(snap_idx + 1, len(recs)):
        r = recs[i]
        if r["type"] != "depth":
            continue
        d = r["data"]; U, u = d["U"], d["u"]
        pre_snapshot_depths += 1
        if U <= need_id <= u:
            bracket_idx = i; bracket_U = U; bracket_u = u
            break
        else:
            if u <= snap_id:
                bad_presnapshot += 1

    if bracket_idx is None:
        raise ValueError(f"No bracketing depth event found after snapshot {snap_idx} (snap_id={snap_id}).")

    return DepthCheckResult(
        snap_id=snap_id,
        need_id=need_id,
        bracket_idx=bracket_idx,
        bracket_U=bracket_U,
        bracket_u=bracket_u,
        bracket_ok=True,
        pre_snapshot_depths=pre_snapshot_depths,
        bad_presnapshot_depths=bad_presnapshot,
    )

# ---------- Replay -----------------------------------------------------------
# ---------------------------------------------------------------------------
def replay_depths(
    recs: List[Dict[str, Any]],
    start_idx: int,
    snap_rec: Dict[str, Any],
    *,
    strict_gap: bool = False,   # Spot-style U/u rule
    use_pu: bool = False        # Futures: enforce msg["pu"] == local_id
) -> Tuple[ContinuityResult, BookSanity]:
    """
    Re-apply depth deltas from `start_idx` onward onto the snapshot book.
    - strict_gap=False (default)  : gap only if U starts *after* local_id+1 (Spot relaxed rule)
    - strict_gap=True             : gap if U > local_id+1 (no overlap allowed)
    - use_pu=True                 : in ADDITION require msg["pu"] == local_id  (Futures rule)
    """
    snap_id = snap_rec["data"]["lastUpdateId"]
    bids = {float(p): float(q) for p, q in snap_rec["data"]["bids"]}
    asks = {float(p): float(q) for p, q in snap_rec["data"]["asks"]}

    local_id = snap_id
    applied = ignored_old = gaps = crossed_count = 0
    first_gap_at: Optional[int] = None
    first_event = True

    for i in range(start_idx, len(recs)):
        r = recs[i]
        if r["type"] != "depth":
            continue
        d = r["data"]; U, u = d["U"], d["u"]

        # ---- continuity checks ---------------------------------------
        if first_event:
            first_event = False            # the bracketing diff; skip gap logic
        else:
            if use_pu and "pu" in d:
                # Futures strict chain: previous-u must match
                if d["pu"] != local_id:
                    gaps += 1; first_gap_at = i; break
            else:
                # Spot-style gap rules
                if strict_gap:
                    if U > local_id + 1:
                        gaps += 1; first_gap_at = i; break
                else:
                    if U > local_id + 1:
                        gaps += 1; first_gap_at = i; break
        # ----------------------------------------------------------------

        # Ignore fully old events (shouldn’t happen post-bracket)
        if u < local_id:
            ignored_old += 1
            continue

        # Apply bid deltas
        for price, qty in d.get("b", []):
            p = float(price); q = float(qty)
            if q == 0.0: bids.pop(p, None)
            else:        bids[p] = q
        # Apply ask deltas
        for price, qty in d.get("a", []):
            p = float(price); q = float(qty)
            if q == 0.0: asks.pop(p, None)
            else:        asks[p] = q

        local_id = u
        applied += 1

        # sanity: crossed book check
        if bids and asks and max(bids) >= min(asks):
            crossed_count += 1

    # final snapshot sanity
    if bids and asks:
        best_bid = max(bids); best_ask = min(asks)
        spread = best_ask - best_bid
    else:
        best_bid = best_ask = spread = math.nan

    return (
        ContinuityResult(applied, ignored_old, gaps, first_gap_at, local_id),
        BookSanity(applied, crossed_count, best_bid, best_ask, spread)
    )


# ---------- Latency ----------------------------------------------------------
def latency_stats(recs: List[Dict[str, Any]], key: str = "depth") -> LatencyStats:
    vals = []
    for r in recs:
        if r["type"] != key:
            continue
        d = r["data"]
        if "E" not in d:
            continue
        loc_ms = r["ts_local"] / 1e6
        exch_ms = d["E"]
        vals.append(loc_ms - exch_ms)
    if not vals:
        return LatencyStats(0, math.nan, math.nan, math.nan, math.nan, math.nan, math.nan)
    vals.sort()
    def pct(p): return vals[min(max(int(len(vals)*p),0),len(vals)-1)]
    return LatencyStats(len(vals), stats.fmean(vals), pct(0.5), pct(0.95), pct(0.99), vals[0], vals[-1])

# ---------- Top-level --------------------------------------------------------
def validate_capture(
    path: Union[str, Path],
    *,
    snap_choice: Union[str, int] = "last",
    strict_gap: bool = False,
    use_pu: bool = False,          # ← add this
):
    path = Path(path)
    recs = load_raw_records(path)
    snap_idxs = find_snapshots(recs)
    if not snap_idxs:
        raise ValueError("No snapshot records in file.")

    if snap_choice == "last":
        snap_idx = snap_idxs[-1]
    elif snap_choice == "first":
        snap_idx = snap_idxs[0]
    else:
        snap_idx = snap_choice

    dchk = check_bracket_from_idx(recs, snap_idx)
    snap_rec = recs[snap_idx]
    cont, sanity = replay_depths(recs, dchk.bracket_idx, snap_rec, strict_gap=strict_gap)
    lat_depth = latency_stats(recs, "depth")
    lat_trade = latency_stats(recs, "trade")
    summary = {
        "file": str(path),
        "records_total": len(recs),
        "snapshots_found": len(snap_idxs),
        "snapshot_index_used": snap_idx,
        "snap_id": dchk.snap_id,
        "need_id": dchk.need_id,
        "bracket_index": dchk.bracket_idx,
        "bracket_event_U": dchk.bracket_U,
        "bracket_event_u": dchk.bracket_u,
        "bracket_ok": dchk.bracket_ok,
        "pre_snapshot_depths_seen": dchk.pre_snapshot_depths,
        "bad_presnapshot_depths_written": dchk.bad_presnapshot_depths,
        "applied_depth_events": cont.applied_events,
        "ignored_old_events": cont.ignored_old,
        "gaps_detected": cont.gaps,
        "first_gap_at_record": cont.first_gap_at,
        "final_update_id": cont.last_update_id,
        "crossed_books": sanity.crossed_count,
        "final_best_bid": sanity.best_bid,
        "final_best_ask": sanity.best_ask,
        "final_spread": sanity.spread,
        "latency_depth_ms_mean": lat_depth.mean_ms,
        "latency_depth_ms_p95": lat_depth.p95_ms,
        "latency_trade_ms_mean": lat_trade.mean_ms,
        "latency_trade_ms_p95": lat_trade.p95_ms,
    }
    return summary, recs