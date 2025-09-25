# --------------------- bar_builder_spot.py  (fixed) ---------------------
"""
Spot / Futures Bar Builder
--------------------------
* Starts bars only AFTER the snapshot is bracketed
* Works with the 'bracket_flag' injected by load_clean_segment()
* No packaging required – drop into notebook cell.
"""
from .state_engine import BucketConfig, SpotOrderBookState
import gzip, json, pathlib, pandas as pd
from typing import List, Dict, Any


# ── helper: newest file -------------------------------------------------------
def latest_capture_path(symbol: str, raw_dir: pathlib.Path) -> pathlib.Path:
    paths = list(raw_dir.glob(f"{symbol}_*.jsonl.gz"))
    if not paths:
        raise FileNotFoundError(f"No capture files for {symbol} in {raw_dir}")
    return max(paths, key=lambda p: p.stat().st_mtime)

# ── helper: load segment & mark bracket diff ---------------------------------
def load_clean_segment(path: pathlib.Path) -> tuple[dict, List[Dict[str,Any]]]:
    recs: list[dict] = []
    with gzip.open(path, "rt") as fh:
        for ln in fh:
            recs.append(json.loads(ln))

    # -- locate last snapshot --------------------------------------------------
    snap_idx = max(i for i,r in enumerate(recs) if r["type"] == "snapshot")
    snapshot = recs[snap_idx]["data"]
    snap_id  = snapshot["lastUpdateId"]
    need_id  = snap_id + 1

    # -- scan forward for FIRST depth that brackets snapshot ------------------
    i = snap_idx + 1
    while i < len(recs):
        r = recs[i]
        if r["type"] == "depth":
            d = r["data"]
            if d["U"] <= need_id <= d["u"]:
                break               # found bracket
        i += 1
    else:
        raise RuntimeError("No bracketing diff found!")

    bracket_idx = i
    # -- build events list from bracket onward --------------------------------
    events: list[dict] = []
    for j, r in enumerate(recs[bracket_idx:]):
        if r["type"] == "depth":
            d  = r["data"]
            ts = d.get("E") or r["ts_local"] // 1_000_000
            ev = {"etype":"depth","ts":ts,
                  "U":d["U"],"u":d["u"],
                  "b":d.get("b",[]),"a":d.get("a",[])}
            if j == 0:
                ev["bracket_flag"] = True
            events.append(ev)
        elif r["type"] == "trade":
            d  = r["data"]
            ts = d.get("E") or r["ts_local"] // 1_000_000
            events.append({"etype":"trade","ts":ts,
                           "p":float(d["p"]),"q":float(d["q"]),"m":d["m"]})
    # order by (ts,U) for safety
    events.sort(key=lambda e: (e["ts"], e.get("U", 0)))
    return snapshot, events

# ── bar builder --------------------------------------------------------------
def build_spot_bars(snapshot: dict,
                    events: List[Dict[str,Any]],
                    bucket_cfg: BucketConfig,
                    bar_seconds: int = 1) -> pd.DataFrame:

    if not events:
        return pd.DataFrame()

    # drop any pre-bracket events (should already be trimmed)
    first_bracket_idx = next(i for i,e in enumerate(events)
                             if e.get("bracket_flag", False))
    events = events[first_bracket_idx:]
    bracket_ts = events[0]["ts"]

    engine = SpotOrderBookState.from_snapshot(snapshot)

    # first bar closes at next whole multiple of bar_seconds
    cur_bar_end = ((bracket_ts // (bar_seconds*1000)) + 1) * (bar_seconds*1000)

    def reset_acc():
        return dict(mid_open=None, mid_high=-1e99, mid_low=1e99,
                    spread_open=None, mid_close=None, spread_close=None,
                    top_bid_open=None, top_ask_open=None,
                    trade_ct=0, trade_vol_buy=0.0, trade_vol_sell=0.0,
                    ofi_total=0.0)

    acc = reset_acc()
    bar_rows: list[dict] = []
    last_mid    = engine.mid()
    last_spread = engine.spread()

    for ev in events:
        # roll bars forward
        while ev["ts"] >= cur_bar_end:
            snap_row = engine.snapshot_buckets(bucket_cfg)
            bar_rows.append(dict(
                ts=cur_bar_end,
                mid_open=acc["mid_open"],
                mid_high=acc["mid_high"] if acc["mid_high"]!=-1e99 else last_mid,
                mid_low =acc["mid_low"]  if acc["mid_low"] != 1e99 else last_mid,
                mid_close=last_mid,
                spread_open=acc["spread_open"],
                spread_close=last_spread,
                top_bid_qty_open=acc["top_bid_open"],
                top_ask_qty_open=acc["top_ask_open"],
                top_bid_qty_close=snap_row["top_bid_qty"],
                top_ask_qty_close=snap_row["top_ask_qty"],
                ofi_total=acc["ofi_total"],
                trade_ct=acc["trade_ct"],
                trade_vol_buy=acc["trade_vol_buy"],
                trade_vol_sell=acc["trade_vol_sell"],
                trade_imbalance=acc["trade_vol_buy"]-acc["trade_vol_sell"],
                **{k:v for k,v in snap_row.items()
                   if k.startswith(("b","a","o"))}
            ))
            cur_bar_end += bar_seconds*1000
            acc = reset_acc()

        # apply event ----------------------------------------------------------
        if ev["etype"] == "depth":
            summary = engine.apply_depth_event(ev["U"],ev["u"],ev["b"],ev["a"])
            if not summary:          # should not happen
                continue
            last_mid = ((summary["best_bid"]+summary["best_ask"])/2
                        if summary["best_bid"] and summary["best_ask"] else None)
            last_spread = summary["spread"]

            if acc["mid_open"] is None:
                acc["mid_open"] = last_mid
                acc["spread_open"] = last_spread
                acc["top_bid_open"] = summary["best_bid"] and engine.bids.levels.get(summary["best_bid"],0.0)
                acc["top_ask_open"] = summary["best_ask"] and engine.asks.levels.get(summary["best_ask"],0.0)

            if last_mid is not None:
                acc["mid_high"] = max(acc["mid_high"], last_mid)
                acc["mid_low"]  = min(acc["mid_low"], last_mid)

            acc["ofi_total"] += summary["net_bid_qty"] - summary["net_ask_qty"]

        else:  # trade
            acc["trade_ct"] += 1
            if ev["m"]:
                acc["trade_vol_sell"] += ev["q"]
            else:
                acc["trade_vol_buy"]  += ev["q"]

    df = pd.DataFrame(bar_rows).set_index("ts").sort_index()
    df.index = pd.to_datetime(df.index, unit="ms")

    # fill overflow cols with 0
    overflow_cols = [c for c in df.columns if c.startswith("o")]
    df[overflow_cols] = df[overflow_cols].fillna(0.0)
    df[["mid_high","mid_low"]] = df[["mid_high","mid_low"]].fillna(df["mid_open"])
    return df