#!/usr/bin/env python3
"""
ORDER 154 (amended 2026-12-20): pull 1-minute perp candles for the 29
universe.json perps to the Vault. Never run on the mini -- the DB this
writes lives entirely on /Volumes/Vault.

Per coin:
  - coinbase_intx: from Coinbase's own measured history start (probed by
    binary search, scripts/order154_coinbase_depth_probe.py) up to the
    2026-10-01T09:00:00Z migration seam. 28 of the 29 (not COIN50, which
    has no Coinbase INTX perp product at all).
  - deribit: from the seam to "now" (captured once at job-list build time).
  - deribit, EXTRA: for BTC, ETH, SOL only, from 2022-03-01T00:00:00Z up to
    that coin's own Coinbase start -- Deribit's history is deeper than
    Coinbase's for just these three, per the order.

This is a large, multi-hour pull (~110k Coinbase calls alone, measured
by the depth probe at 350 bars/call). It is written to resume: progress
is checkpointed to the `checkpoint` table after every chunk, so killing
and re-running this script picks up exactly where it left off instead of
re-fetching anything. Every write to `candles_1m` uses the table's own
(product_id, ts) primary key with INSERT OR IGNORE, so a re-fetched chunk
(e.g. after a crash mid-chunk) can never duplicate a row.

  python3 scripts/order154_1m_perp_pull.py                   # resume/run everything
  python3 scripts/order154_1m_perp_pull.py --symbols BTC,ETH # subset
  python3 scripts/order154_1m_perp_pull.py --status          # print checkpoint progress, do nothing else
"""
import argparse, json, os, sqlite3, sys, threading, time, urllib.error, urllib.request
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
UNIVERSE = os.path.join(REPO, "universe.json")
DB_PATH = "/Volumes/Vault/daedalus_archive/collector/candles_1m_perps.db"
DEPTH_PROBE_CACHE = "/Volumes/Vault/daedalus_archive/collector/order154_coinbase_depth.json"

SEAM_S = int(datetime(2026, 10, 1, 9, 0, 0, tzinfo=timezone.utc).timestamp())
DERIBIT_DEEP_START_S = int(datetime(2022, 3, 1, tzinfo=timezone.utc).timestamp())
ALIAS = {"PEPE": "1000PEPE", "SHIB": "1000SHIB"}
DEEP_DERIBIT_SYMS = {"BTC", "ETH", "SOL"}

COINBASE_CHUNK_MIN = 350  # Coinbase brokerage candles hard cap per call
DERIBIT_CHUNK_MIN = 5000  # Deribit get_tradingview_chart_data cap (5,001 observed ceiling)

_cb_lock, _cb_next = threading.Lock(), [0.0]
_dr_lock, _dr_next = threading.Lock(), [0.0]


def _throttled_get(url, lock, next_box, rate_per_s, retries=6):
    for k in range(retries):
        with lock:
            wait = max(0.0, next_box[0] - time.time())
            next_box[0] = max(time.time(), next_box[0]) + 1.0 / rate_per_s
        time.sleep(wait)
        req = urllib.request.Request(url, headers={"User-Agent": "daedalus-collector/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(2 ** k); continue
            if k == retries - 1:
                raise RuntimeError(f"HTTP {e.code} on {url}")
            time.sleep(1 + k)
        except Exception:
            if k == retries - 1:
                raise
            time.sleep(1 + k)
    raise RuntimeError(f"exhausted retries: {url}")


def coinbase_get(url):
    return _throttled_get(url, _cb_lock, _cb_next, rate_per_s=5.0)


def deribit_get(url):
    return _throttled_get(url, _dr_lock, _dr_next, rate_per_s=5.0)


def init_db(con):
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("""CREATE TABLE IF NOT EXISTS candles_1m (
        product_id TEXT, ts INTEGER, open REAL, high REAL, low REAL, close REAL,
        volume REAL, venue TEXT, PRIMARY KEY (product_id, ts))""")
    con.execute("""CREATE TABLE IF NOT EXISTS checkpoint (
        job_key TEXT PRIMARY KEY, next_start_s INTEGER, done INTEGER DEFAULT 0,
        updated_at TEXT)""")
    con.commit()


def build_jobs(uni, now_s, depths):
    jobs = []  # (job_key, pid, name_kind, venue, start_s, end_s)
    for sym in uni:
        base = ALIAS.get(sym, sym)
        pid = f"{base}-PERP"
        if sym != "COIN50":
            start_iso = depths.get(sym)
            if start_iso and start_iso != "NO_DATA_EVEN_NEAR_CUTOVER":
                cb_start_s = int(datetime.strptime(start_iso, "%Y-%m-%d")
                                  .replace(tzinfo=timezone.utc).timestamp())
                jobs.append((f"{pid}|coinbase_intx", pid, base, "coinbase_intx", cb_start_s, SEAM_S))
                if sym in DEEP_DERIBIT_SYMS and DERIBIT_DEEP_START_S < cb_start_s:
                    jobs.append((f"{pid}|deribit_deep", pid, base, "deribit",
                                 DERIBIT_DEEP_START_S, cb_start_s))
        jobs.append((f"{pid}|deribit", pid, base, "deribit", SEAM_S, now_s))
    return jobs


def fetch_coinbase_chunk(cb_name, start_s, width_min):
    url = (f"https://api.coinbase.com/api/v3/brokerage/market/products/{cb_name}-PERP-INTX/candles"
           f"?granularity=ONE_MINUTE&start={start_s}&end={start_s + width_min * 60}&limit={width_min}")
    d = coinbase_get(url)
    out = []
    for c in (d or {}).get("candles") or []:
        out.append((int(c["start"]), float(c["open"]), float(c["high"]), float(c["low"]),
                    float(c["close"]), float(c["volume"])))
    return out


def fetch_deribit_chunk(dr_name, start_s, end_s):
    url = (f"https://www.deribit.com/api/v2/public/get_tradingview_chart_data?instrument_name="
           f"{dr_name}_USDC-PERPETUAL&start_timestamp={start_s * 1000}&end_timestamp={end_s * 1000}"
           f"&resolution=1")
    d = deribit_get(url)
    res = (d or {}).get("result") or {}
    ticks = res.get("ticks") or []
    out = []
    for i, t_ms in enumerate(ticks):
        t_s = t_ms // 1000
        if t_s < start_s or t_s >= end_s:
            continue
        out.append((t_s, res["open"][i], res["high"][i], res["low"][i], res["close"][i], res["volume"][i]))
    return out


def run_job(job_key, pid, name, venue, start_s, end_s, dbfile, log):
    con = sqlite3.connect(dbfile, timeout=60)
    row = con.execute("SELECT next_start_s, done FROM checkpoint WHERE job_key=?", (job_key,)).fetchone()
    cur = row[0] if row and not row[1] else start_s
    if row and row[1]:
        con.close()
        return  # already done
    chunk_min = COINBASE_CHUNK_MIN if venue == "coinbase_intx" else DERIBIT_CHUNK_MIN
    chunk_s = chunk_min * 60
    inserted_total = 0
    while cur < end_s:
        nxt = min(cur + chunk_s, end_s)
        try:
            if venue == "coinbase_intx":
                bars = fetch_coinbase_chunk(name, cur, chunk_min)
            else:
                bars = fetch_deribit_chunk(name, cur, nxt)
        except Exception as e:
            log(f"{job_key}: FAILED at cur={cur}: {e}")
            con.close()
            return
        with con:
            con.executemany(
                "INSERT OR IGNORE INTO candles_1m VALUES (?,?,?,?,?,?,?,?)",
                [(pid, ts, o, h, l, c, v, venue) for ts, o, h, l, c, v in bars])
            con.execute(
                "INSERT INTO checkpoint VALUES (?,?,0,?) "
                "ON CONFLICT(job_key) DO UPDATE SET next_start_s=excluded.next_start_s, updated_at=excluded.updated_at",
                (job_key, nxt, datetime.now(timezone.utc).isoformat()))
        inserted_total += len(bars)
        cur = nxt
    with con:
        con.execute("UPDATE checkpoint SET done=1, updated_at=? WHERE job_key=?",
                     (datetime.now(timezone.utc).isoformat(), job_key))
    log(f"{job_key}: DONE, {inserted_total} bars this run")
    con.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--workers", type=int, default=4)
    a = ap.parse_args()

    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    con = sqlite3.connect(DB_PATH)
    init_db(con)

    if a.status:
        rows = con.execute("SELECT job_key, next_start_s, done, updated_at FROM checkpoint ORDER BY job_key").fetchall()
        tot = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        print(f"candles_1m rows: {tot}")
        for jk, ns, done, ua in rows:
            print(f"  {jk:<28} {'DONE' if done else f'next_start={ns}'}  updated={ua}")
        con.close()
        return

    uni = json.load(open(UNIVERSE))["perps"]
    if a.symbols:
        wanted = set(s.strip() for s in a.symbols.split(","))
        uni = [s for s in uni if s in wanted]

    depths = json.load(open(DEPTH_PROBE_CACHE))
    now_s = int(time.time()) - 120  # stay a couple minutes behind live to avoid an in-progress bar
    jobs = build_jobs(uni, now_s, depths)
    con.close()

    log_path = os.path.join(os.path.dirname(DB_PATH), "order154_pull.log")

    def log(msg):
        line = f"{datetime.now(timezone.utc).isoformat()} {msg}"
        print(line, flush=True)
        with open(log_path, "a") as fh:
            fh.write(line + "\n")

    log(f"START, {len(jobs)} jobs queued, {a.workers} workers")
    with ThreadPoolExecutor(a.workers) as ex:
        list(ex.map(lambda j: run_job(*j, DB_PATH, log), jobs))
    log("ALL JOBS DONE (or failed -- check log above for FAILED lines)")


if __name__ == "__main__":
    sys.exit(main() or 0)
