#!/usr/bin/env python3
"""
Deribit 1-minute perp candle backfill -- ORDER 154.

Coinbase INTX's candle API is dead: api.international.coinbase.com/api/v1
now 301-redirects straight to https://www.deribit.com/ (probed 2026-12-18
22:52Z) -- not a Deribit API response, the whole INTX product surface is
gone. So this pulls 1-minute OHLCV from Deribit's public API for the full
span of each instrument's own listing history. venue="deribit" on every row;
no INTX rows exist in this file by construction, so there is no blending to
guard against.

Landmine (COLLECTOR, 2026-12-18T22:44:44Z receipt): get_tradingview_chart_data
silently truncates an oversized window from the START, anchored to
end_timestamp, capped at 5,001 ticks regardless of resolution -- not a
time-width limit. This script never requests more than CHUNK_MIN minutes per
call and asserts the first tick returned equals the requested start on every
response. --selftest proves that assertion catches a deliberately oversized
request before any real history is pulled.

Vault-only output: /Volumes/Vault/perp_1m/perp_candles_1m.db
Nothing large ever touches the mini's disk -- this script and its log are the
only things that live here. A disk guard refuses to start the bulk pull below
MIN_FREE_GB_START and aborts mid-run below MIN_FREE_GB_STOP, saving per-symbol
progress in the Vault db itself so a stop loses nothing.

  python3 scripts/perp_1m_backfill.py --selftest          # prove the truncation assertion fires
  python3 scripts/perp_1m_backfill.py --disk-check        # print live free space, exit
  python3 scripts/perp_1m_backfill.py --symbols BTC,ETH   # bulk pull, resumable, subset for testing
  python3 scripts/perp_1m_backfill.py                     # all 29 coins in ORDER 154
  python3 scripts/perp_1m_backfill.py --report            # markdown report from whatever's in the Vault db now
"""
import argparse, csv, json, os, shutil, sqlite3, sys, time
import urllib.error, urllib.request
from datetime import datetime, timezone

DERIBIT = "https://www.deribit.com/api/v2"
VAULT_DIR = "/Volumes/Vault/perp_1m"
VAULT_DB = os.path.join(VAULT_DIR, "perp_candles_1m.db")
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
CANDLES_DIR = os.path.join(REPO, "archive", "coinbase_intx", "candles_intx")
LOGFILE = os.path.join(HERE, "perp_1m_backfill.log")

CHUNK_MIN = 5000          # ORDER 154: at most 5,000 minutes per call
CHUNK_S = CHUNK_MIN * 60
SLEEP = 0.2                # 5 req/s, matches deribit_candles_topup.py's live convention
MIN_FREE_GB_START = 6.0
MIN_FREE_GB_STOP = 4.0

# ORDER 154's 29-coin list, in order given. Each maps straight to a Deribit
# <BASE>_USDC-PERPETUAL instrument -- confirmed live 2026-12-18, no aliasing
# needed (1000PEPE/1000SHIB/COIN50 are Deribit's own instrument base names).
COINS = ["BTC", "ETH", "SOL", "XRP", "DOGE", "LINK", "AVAX", "ADA", "LTC",
         "BCH", "DOT", "SUI", "NEAR", "AAVE", "UNI", "ATOM", "APT", "ARB",
         "OP", "INJ", "HBAR", "XLM", "ENA", "ONDO", "ZEC", "PAXG",
         "1000PEPE", "1000SHIB", "COIN50"]


class DiskGuardStop(Exception):
    pass


def log(msg):
    line = f"{datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')} {msg}"
    print(line, flush=True)
    with open(LOGFILE, "a") as fh:
        fh.write(line + "\n")


def utcnow():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def free_gb(path="/"):
    return shutil.disk_usage(path).free / 1e9


def get(url, retries=6):
    last = None
    for a in range(retries):
        req = urllib.request.Request(url, headers={"User-Agent": "daedalus-collector/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            body = e.read().decode()[:200]
            if e.code == 429:
                time.sleep(2 ** a); last = f"429 {body}"; continue
            raise RuntimeError(f"HTTP {e.code} on {url} :: {body}")
        except Exception as e:
            last = f"{type(e).__name__}: {e}"; time.sleep(1 + a)
    raise RuntimeError(f"failed after {retries} tries: {url} :: {last}")


def discover_instruments():
    insts = (get(f"{DERIBIT}/public/get_instruments?currency=USDC&kind=future&expired=false")
             or {}).get("result") or []
    return {i["instrument_name"].split("_USDC-PERPETUAL")[0]: i
            for i in insts if i.get("settlement_period") == "perpetual"}


def fetch_chunk(name, start_s, end_s):
    """One call, <=CHUNK_MIN minutes wide. Raises AssertionError if the venue
    truncated from the start instead of honoring the requested window."""
    d = get(f"{DERIBIT}/public/get_tradingview_chart_data?instrument_name={name}"
            f"&start_timestamp={start_s*1000}&end_timestamp={end_s*1000}&resolution=1")
    res = (d or {}).get("result") or {}
    ticks = res.get("ticks") or []
    if ticks:
        first_s = ticks[0] // 1000
        if first_s != start_s:
            raise AssertionError(
                f"TRUNCATION: requested start={start_s} "
                f"({datetime.fromtimestamp(start_s, timezone.utc).isoformat()}) but first "
                f"tick={first_s} ({datetime.fromtimestamp(first_s, timezone.utc).isoformat()}) "
                f"-- window was {((end_s-start_s)//60)} min wide")
    return res, ticks


def selftest():
    """Deliberately request a window wider than the 5,001-tick cap and show
    the assertion above catches the resulting truncation. Per standing law:
    a control that's never been made to fail is not a control."""
    insts = discover_instruments()
    name = insts["BTC"]["instrument_name"]
    start_s = int(datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp())
    oversized_end = start_s + 20000 * 60  # 20,000 min >> the 5,001-tick cap
    log(f"SELFTEST: requesting a deliberately oversized window on {name} "
        f"(20,000 min, start={datetime.fromtimestamp(start_s, timezone.utc).isoformat()}) "
        f"-- expect the truncation assertion to fire")
    try:
        res, ticks = fetch_chunk(name, start_s, oversized_end)
        log(f"SELFTEST FAIL: no assertion raised -- got {len(ticks)} ticks starting at "
            f"{datetime.fromtimestamp(ticks[0]//1000, timezone.utc).isoformat() if ticks else 'n/a'}. "
            f"Do not trust CHUNK_MIN until this is understood.")
        return False
    except AssertionError as e:
        log(f"SELFTEST PASS: assertion caught the truncation -- {e}")
        return True


def init_db():
    os.makedirs(VAULT_DIR, exist_ok=True)
    conn = sqlite3.connect(VAULT_DB)
    conn.execute("""CREATE TABLE IF NOT EXISTS candles_1m (
        symbol TEXT NOT NULL, venue TEXT NOT NULL, ts_utc TEXT NOT NULL,
        open REAL, high REAL, low REAL, close REAL, volume REAL,
        PRIMARY KEY (symbol, venue, ts_utc))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS _progress (
        symbol TEXT PRIMARY KEY, next_start_ts INTEGER, done INTEGER DEFAULT 0,
        calls INTEGER DEFAULT 0, started_at TEXT, finished_at TEXT, updated_at TEXT)""")
    conn.commit()
    return conn


def pull_symbol(conn, sym, inst):
    name = inst["instrument_name"]
    creation_s = inst["creation_timestamp"] // 1000
    now_s = (int(time.time()) // 60) * 60

    row = conn.execute("SELECT next_start_ts, done, calls FROM _progress WHERE symbol=?",
                        (sym,)).fetchone()
    if row and row[1]:
        log(f"{sym}: already done (resume would no-op) -- skipping. Delete its _progress row to redo.")
        return {"sym": sym, "rows": 0, "calls": 0, "skipped": True}

    start_s = row[0] if row else creation_s
    if not row:
        conn.execute("INSERT INTO _progress (symbol, next_start_ts, calls, started_at, updated_at) "
                     "VALUES (?,?,0,?,?)", (sym, start_s, utcnow(), utcnow()))
        conn.commit()

    cur, calls_this_run, rows_written = start_s, 0, 0
    while cur < now_s:
        if free_gb() < MIN_FREE_GB_STOP:
            conn.execute("UPDATE _progress SET next_start_ts=?, calls=calls+?, updated_at=? WHERE symbol=?",
                         (cur, calls_this_run, utcnow(), sym))
            conn.commit()
            raise DiskGuardStop(f"{sym}: mini free space {free_gb():.2f} GB < {MIN_FREE_GB_STOP} GB "
                                 f"stop threshold, mid-run at ts={cur}. Progress saved -- resumable.")

        end_s = min(cur + CHUNK_S, now_s)
        res, ticks = fetch_chunk(name, cur, end_s)   # AssertionError propagates, symbol halts, not advanced
        calls_this_run += 1

        if ticks:
            batch = []
            for i, t_ms in enumerate(ticks):
                ts_s = t_ms // 1000
                batch.append((sym, "deribit",
                               datetime.fromtimestamp(ts_s, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                               res["open"][i], res["high"][i], res["low"][i],
                               res["close"][i], res["volume"][i]))
            conn.executemany("INSERT OR REPLACE INTO candles_1m VALUES (?,?,?,?,?,?,?,?)", batch)
            rows_written += len(batch)

        cur = end_s
        conn.execute("UPDATE _progress SET next_start_ts=?, calls=calls+1, updated_at=? WHERE symbol=?",
                     (cur, utcnow(), sym))
        conn.commit()
        time.sleep(SLEEP)

    conn.execute("UPDATE _progress SET done=1, finished_at=?, updated_at=? WHERE symbol=?",
                 (utcnow(), utcnow(), sym))
    conn.commit()
    log(f"{sym}: DONE, +{rows_written} rows this run, {calls_this_run} calls this run, "
        f"up to {datetime.fromtimestamp(now_s, timezone.utc).isoformat()}")
    return {"sym": sym, "rows": rows_written, "calls": calls_this_run, "skipped": False}


def load_intx_15m(pid):
    """Read candles_intx/<pid>_FIFTEEN_MINUTE.csv into {ts_iso: row}."""
    fp = os.path.join(CANDLES_DIR, f"{pid}_FIFTEEN_MINUTE.csv")
    if not os.path.exists(fp):
        return None, fp
    out = {}
    with open(fp) as fh:
        for r in csv.DictReader(fh):
            out[r["ts"]] = r
    return out, fp


def rollup_1m_to_15m(conn, sym):
    """Group this symbol's 1-minute rows into 15-minute buckets (floor-aligned,
    bucket start timestamp), OHLC + summed volume."""
    rows = conn.execute(
        "SELECT ts_utc, open, high, low, close, volume FROM candles_1m "
        "WHERE symbol=? ORDER BY ts_utc", (sym,)).fetchall()
    buckets = {}
    for ts_utc, o, h, l, c, v in rows:
        dt = datetime.strptime(ts_utc, "%Y-%m-%dT%H:%M:%SZ")
        floor_min = (dt.minute // 15) * 15
        bkey = dt.replace(minute=floor_min, second=0).strftime("%Y-%m-%dT%H:%M:%SZ")
        b = buckets.setdefault(bkey, {"o": o, "h": h, "l": l, "c": c, "v": 0.0, "n": 0})
        b["h"] = max(b["h"], h); b["l"] = min(b["l"], l); b["c"] = c
        b["v"] += (v or 0.0); b["n"] += 1
    return buckets


def check_against_15m(conn, sym, pid):
    intx, fp = load_intx_15m(pid)
    if intx is None:
        return {"status": f"no 15-min file at {fp}", "match_rate": None, "worst": []}
    rolled = rollup_1m_to_15m(conn, sym)
    overlap = [k for k in rolled if k in intx]
    if not overlap:
        return {"status": "no overlapping 15-min buckets", "match_rate": None, "worst": []}
    mism = []
    ok = 0
    for k in overlap:
        a, b = rolled[k], intx[k]
        try:
            bC, bH, bL, bV = float(b["close"]), float(b["high"]), float(b["low"]), float(b["volume"])
        except (TypeError, ValueError):
            continue
        close_rel = abs(a["c"] - bC) / max(abs(bC), 1e-9)
        hi_rel = abs(a["h"] - bH) / max(abs(bH), 1e-9)
        lo_rel = abs(a["l"] - bL) / max(abs(bL), 1e-9)
        vol_rel = abs(a["v"] - bV) / max(abs(bV), 1e-9) if bV else abs(a["v"] - bV)
        worst_rel = max(close_rel, hi_rel, lo_rel)
        if worst_rel < 1e-4 and (vol_rel < 0.02 or abs(a["v"] - bV) < 1e-6):
            ok += 1
        else:
            mism.append((k, worst_rel, vol_rel, a, b))
    mism.sort(key=lambda x: -x[1])
    return {
        "status": "ok",
        "n_overlap": len(overlap),
        "n_match": ok,
        "match_rate": ok / len(overlap) if overlap else None,
        "worst": mism[:3],
    }


def report_markdown(conn, coins):
    lines = [f"# ORDER 154 -- Deribit 1-minute perp backfill report (generated {utcnow()})\n",
             "Source: Deribit public API only -- Coinbase INTX's candle endpoint confirmed dead "
             "(301-redirects to deribit.com, not a Deribit API response), probed 2026-12-18 22:52Z. "
             "Every row venue='deribit'.\n"]
    insts = discover_instruments()
    for sym in coins:
        pid = f"{sym}-PERP"
        prog = conn.execute("SELECT next_start_ts, done, calls, started_at, finished_at FROM "
                             "_progress WHERE symbol=?", (sym,)).fetchone()
        rows = conn.execute("SELECT COUNT(*), MIN(ts_utc), MAX(ts_utc) FROM candles_1m WHERE symbol=?",
                             (sym,)).fetchone()
        n, first, last = rows
        venues = conn.execute("SELECT venue, COUNT(*) FROM candles_1m WHERE symbol=? GROUP BY venue",
                               (sym,)).fetchall()
        lines.append(f"## {sym}")
        if sym not in insts:
            lines.append("MISSING: no Deribit USDC-margined perpetual instrument for this base.\n")
            continue
        if n == 0:
            lines.append("UNMEASURED: no rows pulled yet (not started or disk-blocked before any chunk landed).\n")
            continue
        # largest gap, in minutes
        all_ts = [r[0] for r in conn.execute(
            "SELECT ts_utc FROM candles_1m WHERE symbol=? ORDER BY ts_utc", (sym,))]
        gaps = []
        for i in range(1, len(all_ts)):
            d0 = datetime.strptime(all_ts[i-1], "%Y-%m-%dT%H:%M:%SZ")
            d1 = datetime.strptime(all_ts[i], "%Y-%m-%dT%H:%M:%SZ")
            gaps.append((d1 - d0).total_seconds() / 60)
        largest_gap = max(gaps) if gaps else 0
        d_first = datetime.strptime(first, "%Y-%m-%dT%H:%M:%SZ")
        d_last = datetime.strptime(last, "%Y-%m-%dT%H:%M:%SZ")
        expected = int((d_last - d_first).total_seconds() / 60) + 1
        missing = expected - n
        chk = check_against_15m(conn, sym, pid)
        done_flag = "done" if (prog and prog[1]) else ("in progress" if prog else "not started")
        lines.append(f"- first bar: {first}  last bar: {last}  rows: {n}  status: {done_flag}")
        lines.append(f"- missing minutes: {missing} (expected {expected})  largest gap: {largest_gap:.0f} min")
        lines.append(f"- venue split: {dict(venues)}")
        if chk["match_rate"] is not None:
            lines.append(f"- 15-min check vs candles_intx: {chk['n_match']}/{chk['n_overlap']} "
                         f"buckets match ({chk['match_rate']*100:.2f}%)")
            for k, rel, volrel, a, b in chk["worst"]:
                lines.append(f"    worst: {k} rolled-up close/high/low={a['c']}/{a['h']}/{a['l']} "
                             f"vol={a['v']:.4f} vs archive close/high/low={b['close']}/{b['high']}/{b['low']} "
                             f"vol={b['volume']} (rel diff {rel:.2e})")
        else:
            lines.append(f"- 15-min check vs candles_intx: {chk['status']}")
        if prog and prog[2]:
            lines.append(f"- calls made (cumulative across runs): {prog[2]}")
        lines.append("")
    if os.path.exists(VAULT_DB):
        lines.append(f"\nDB size on Vault: {os.path.getsize(VAULT_DB)/1e9:.3f} GB at {VAULT_DB}")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--disk-check", action="store_true")
    ap.add_argument("--symbols", help="comma-separated subset, default all 29")
    ap.add_argument("--report", action="store_true")
    a = ap.parse_args()

    if a.disk_check:
        g = free_gb()
        print(f"mini free: {g:.2f} GB  need >= {MIN_FREE_GB_START} GB to start, "
              f"stop if < {MIN_FREE_GB_STOP} GB mid-run  "
              f"{'OK TO START' if g >= MIN_FREE_GB_START else 'BLOCKED'}")
        return 0

    if a.selftest:
        return 0 if selftest() else 1

    coins = [s.strip() for s in a.symbols.split(",")] if a.symbols else COINS

    if a.report:
        conn = init_db()
        print(report_markdown(conn, coins))
        return 0

    g = free_gb()
    if g < MIN_FREE_GB_START:
        log(f"REFUSING TO START: mini free space {g:.2f} GB < {MIN_FREE_GB_START} GB. "
            f"Re-run once disk clears. No bulk pull attempted.")
        return 2

    if not os.path.isdir("/Volumes/Vault"):
        log("REFUSING TO START: /Volumes/Vault is not mounted.")
        return 3
    testfile = os.path.join(VAULT_DIR, ".write_test")
    try:
        os.makedirs(VAULT_DIR, exist_ok=True)
        with open(testfile, "w") as fh:
            fh.write("ok")
        os.remove(testfile)
    except OSError as e:
        log(f"REFUSING TO START: /Volumes/Vault not writable -- {e}")
        return 4

    conn = init_db()
    insts = discover_instruments()
    results = []
    for sym in coins:
        if sym not in insts:
            log(f"{sym}: MISSING -- no Deribit USDC-margined perpetual instrument for this base")
            results.append({"sym": sym, "missing": True})
            continue
        try:
            results.append(pull_symbol(conn, sym, insts[sym]))
        except DiskGuardStop as e:
            log(str(e))
            break
        except AssertionError as e:
            log(f"{sym}: HALTED on truncation assertion -- {e}")
            results.append({"sym": sym, "error": str(e)})
        time.sleep(1.0)

    print(report_markdown(conn, coins))
    return 0


if __name__ == "__main__":
    sys.exit(main())
