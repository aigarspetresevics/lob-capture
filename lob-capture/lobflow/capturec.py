# ─────────────────────────────────────────────────────────────────────────────
#   Unified Spot / Futures capture (bracket-safe, flexible duration)
# ─────────────────────────────────────────────────────────────────────────────
from .config import load_settings, url
import aiohttp, websockets, asyncio, gzip, json, time, datetime as dt
from pathlib import Path

S = load_settings()
print("Depth URL →", url(S.capture.depth_endpoint, "BTCUSDT"))

RAW_FILE = (
    S.capture.raw_dir /
    f"{S.symbols[0]}_{dt.datetime.utcnow():%Y%m%d_%H%M%S}.jsonl.gz"
)

def append_jsonl(obj: dict):
    with gzip.open(RAW_FILE, "ab") as fh:
        fh.write((json.dumps(obj) + "\n").encode())
        
# ── WebSocket listener --------------------------------------------------------
async def listener(uri: str, tag: str, start_event: asyncio.Event,
                   buf: list, *, market: str, last_u_ref: list, append_jsonl_func):
    """
    Generic reader for depth / trade streams.
    Futures gap rule: when live (`start_event.is_set`) ensure msg["pu"] == last_u_ref[0].
    On gap → clear buffer, reset live flag, wait for new bracket.
    """
    ws = await websockets.connect(uri, max_size=2**23)
    try:
        while True:
            rec = {
                "ts_local": time.time_ns(),
                "type": tag,
                "data": json.loads(await ws.recv()),
            }

            # ---------- live futures gap check ----------
            if (market == "futures"
                and tag == "depth"
                and start_event.is_set()
                and last_u_ref[0] is not None):
                d = rec["data"]
                if d.get("pu") != last_u_ref[0]:
                    print("⚠️  GAP in futures diff stream — resyncing...")
                    start_event.clear()   # back to buffering mode
                    buf.clear()
                    last_u_ref[0] = None  # will be set after next bracket
            # --------------------------------------------

            # after live, record last_u for next gap check
            if market == "futures" and tag == "depth" and start_event.is_set():
                last_u_ref[0] = rec["data"]["u"]

            # buffer vs direct-write
            (append_jsonl_fun if start_event.is_set() else buf.append)(rec)
    except asyncio.CancelledError:
        await ws.close()

# ── REST snapshot -------------------------------------------------------------
async def fetch_snapshot(sym: str, tmpl: str, limit: int):
    url_ = tmpl.format(sym=sym, sym_lower=sym.lower(), limit=limit)
    async with aiohttp.ClientSession() as sess:
        async with sess.get(url_) as r:
            return await r.json()

# ── main capture coroutine ----------------------------------------------------
async def capture_one_symbol(
        sym: str,
        *,
        hours: int = 0,
        minutes: int = 0,
        seconds: float = 0.0,
        market: str = "futures",                 # "spot" / "futures"
        bracket_timeout: float = 0.2):

    sym = sym or S.symbols[0]

    RAW_FILE = S.capture.raw_dir / f"{sym}_{dt.datetime.utcnow():%Y%m%d_%H%M%S}.jsonl.gz"

    # ---- keep function name append_jsonl but make it local to bind RAW_FILE ----
    def append_jsonl(obj: dict):
        with gzip.open(RAW_FILE, "ab") as fh:
            fh.write((json.dumps(obj) + "\n").encode())

    # total duration
    total_secs = hours * 3600 + minutes * 60 + seconds
    if total_secs <= 0:
        raise ValueError("Capture duration must be positive.")

    # endpoint selection
    if market == "spot":
        depth_uri = url(S.capture.depth_endpoint,  sym)
        trade_uri = url(S.capture.trade_endpoint,  sym)
        snap_tmpl = S.capture.snapshot_endpoint
        snap_limit = S.capture.depth_limit
    elif market == "futures":
        depth_uri = url(S.capture.fut_depth_endpoint,  sym)
        trade_uri = url(S.capture.fut_trade_endpoint,  sym)
        snap_tmpl = S.capture.fut_snapshot_endpoint
        snap_limit = min(S.capture.depth_limit, 1000) 
    else:
        raise ValueError("market must be 'spot' or 'futures'")

    # mutable holder for last seen `u` (used only in futures gap check)
    last_u_ref = [None]

    start_event = asyncio.Event()
    buf: list = []

    # launch WS tasks
    depth_task = asyncio.create_task(
        listener(depth_uri, "depth", start_event, buf,
                 market=market, last_u_ref=last_u_ref,append_jsonl_func=append_jsonl))
    trade_task = asyncio.create_task(
        listener(trade_uri, "trade", start_event, buf,
                 market=market, last_u_ref=last_u_ref,append_jsonl_func=append_jsonl))

    await asyncio.sleep(0.05)  # tiny buffer window

    attempts = 0
    while not start_event.is_set():
        attempts += 1

        # ① fetch snapshot
        snap = await fetch_snapshot(sym, snap_tmpl, snap_limit)
        snap_id  = snap["lastUpdateId"]
        need_id  = snap_id + 1

        append_jsonl({"ts_local": time.time_ns(), "type": "snapshot", "data": snap})

        deadline     = time.monotonic() + bracket_timeout
        j            = 0
        bracket_idx  = None

        # ② scan buffer for first diff that brackets the snapshot
        while time.monotonic() < deadline and not start_event.is_set():
            await asyncio.sleep(0)
            while j < len(buf):
                rec = buf[j]; j += 1
                if rec["type"] == "depth":
                    d = rec["data"]
                    if d["U"] <= need_id <= d["u"]:
                        bracket_idx = j - 1
                        start_event.set()
                        break

        if start_event.is_set() and bracket_idx is not None:
            dropped_depth = 0
            flushed       = 0
            for rec_flush in buf[bracket_idx:]:
                if rec_flush["type"] == "depth" and rec_flush["data"]["u"] < need_id:
                    dropped_depth += 1
                    continue
                append_jsonl(rec_flush)
                flushed += 1
            buf.clear()

            # baseline for futures gap-check
            if market == "futures":
                last_u_ref[0] = (
                    rec_flush["data"]["u"] if flushed else snap_id
                )

            # meta record
            append_jsonl({
                "ts_local": time.time_ns(),
                "type": "meta_bracket",
                "data": {
                    "market": market,
                    "attempts": attempts,
                    "snap_id": snap_id,
                    "need_id": need_id,
                    "bracket_idx": bracket_idx,
                    "dropped_depth": dropped_depth,
                    "flushed_records": flushed,
                }
            })
            print(f"[{sym} | {market}] Live after {attempts} snapshot attempt(s).")

    # ③ live streaming for the requested duration
    try:
        await asyncio.sleep(total_secs)
    finally:
        depth_task.cancel(); trade_task.cancel()
        await asyncio.gather(depth_task, trade_task, return_exceptions=True)

async def main_capture_loop(
    symbol: str,
    *,
    hours: int = 0,
    minutes: int = 0,
    seconds: float = 0.0,
    market: str = "futures",
    reconnect_delay: int = 5
):
    """
    Main loop to run and auto-restart the capture on network failure.
    Each restart creates a new, independent data file.
    """
    total_duration_seconds = hours * 3600 + minutes * 60 + seconds
    if total_duration_seconds <= 0:
        raise ValueError("Total capture duration must be positive.")
        
    start_time = time.monotonic()
    
    while True:
        elapsed_time = time.monotonic() - start_time
        remaining_time = total_duration_seconds - elapsed_time

        if remaining_time <= 0:
            print("Total desired capture duration reached. Exiting.")
            break

        try:
            print("-" * 50)
            print(f"Starting new capture session for {remaining_time:.2f} seconds.")
            await capture_one_symbol(
                sym=symbol,
                seconds=remaining_time,
                market=market
            )
            # If it completes without error, the total duration is met.
            print("Capture completed successfully without interruption.")
            break
        except (websockets.exceptions.ConnectionClosedError, aiohttp.ClientError) as e:
            print(f"\n--- NETWORK ERROR ---")
            print(f"  Error: {e}")
            print(f"  The current data file has been saved.")
            print(f"  Restarting capture in {reconnect_delay} seconds...")
            print("-" * 21)
            await asyncio.sleep(reconnect_delay)
        except Exception as e:
            print(f"\n--- UNEXPECTED ERROR ---")
            print(f"  Error: {e}")
            print(f"  The current data file has been saved.")
            print(f"  Restarting capture in {reconnect_delay} seconds...")
            print("-" * 24)
            await asyncio.sleep(reconnect_delay)


