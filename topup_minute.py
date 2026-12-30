#!/usr/bin/env python3
"""
topup_minute.py — bring the 1-minute archive FORWARD to now.

WHY THIS EXISTS, and why backfill_minute.py could not do it.
The archive (~/.../archive/candles_1m.db, on Vault) holds real 1-minute bars but
froze 2026-07-27. backfill_minute.py walks the other way: its resume cursor is
    cursor[pid] = (mn - GRAN) if mn is not None else now        # mn = MIN(ts)
i.e. it resumes from each product's OLDEST bar and reaches further back. Pointed
at this archive it would spend hours digging toward 2022 and never touch the
recent hole. The gap is on the NEW side, so it needs a forward walk. Same API,
same window size, same column mapping, opposite direction.

Column mapping is copied from backfill_minute.store() deliberately: Coinbase
Exchange returns [time, LOW, HIGH, open, close, volume] — low and high come
BEFORE open, which is easy to get backwards and silently produces an archive
where every high/low is wrong. c[3]=open c[2]=high c[1]=low c[4]=close.

Idempotent: PRIMARY KEY (ts, product_id, granularity) is real, so INSERT OR
IGNORE makes overlaps and re-runs free. Interrupt and re-run at will.

    python3 topup_minute.py --selftest       # fixtures, no network, no writes
    python3 topup_minute.py --dry-run        # report the gap per product only
    python3 topup_minute.py                  # fill forward to now
    python3 topup_minute.py --products BTC-USD,ETH-USD
"""
import argparse, json, os, sqlite3, sys, time, urllib.request
from datetime import datetime, timezone

API = "https://api.exchange.coinbase.com"
GRAN = 60
WINDOW = 290 * GRAN          # 291 bars < Coinbase's ~300 cap, so no truncation
MAX_EMPTY = 50               # consecutive barren windows (~10 days) before we
                             # call a product finished. Coinbase has real holes
                             # (a ~6.5h one on 2026-05-08 false-stopped the first
                             # backfill at 73 days) so a short gap is NOT an end.
DEFAULT_DB = ("/Volumes/Vault/2024/MS CODE/Projects/CoinLand/"
              "market-data-collector/archive/candles_1m.db")

def iso(ts): return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
def fm(ts):  return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M")

def get(url, retries=4):
    for a in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "coinland-topup/1.0"})
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.load(r)
        except Exception:
            if a == retries: return None
            time.sleep(2 + 3 * a)

def fetch_window(pid, start_ts, end_ts):
    """Newest-first [time, low, high, open, close, volume], or None on error."""
    d = get(f"{API}/products/{pid}/candles?granularity={GRAN}"
            f"&start={iso(start_ts)}&end={iso(end_ts)}")
    return d if isinstance(d, list) else None

def to_rows(pid, rows):
    """Identical mapping to backfill_minute.store(). See the docstring."""
    return [(c[0], pid, GRAN, c[3], c[2], c[1], c[4], c[5]) for c in rows]

def store(con, pid, rows):
    return con.executemany(
        "INSERT OR IGNORE INTO candles "
        "(ts, product_id, granularity, open, high, low, close, volume) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", to_rows(pid, rows)).rowcount

def _selftest():
    # the mapping, against a hand-checked fixture
    fx = [[1790000000, 10.0, 20.0, 12.0, 18.0, 999.0]]   # time, LOW, HIGH, open, close, vol
    r = to_rows("BTC-USD", fx)[0]
    assert r == (1790000000, "BTC-USD", 60, 12.0, 20.0, 10.0, 18.0, 999.0), r
    assert r[3] == 12.0 and r[4] == 20.0 and r[5] == 10.0, "open/high/low mis-mapped"
    print("PASS: open=12 high=20 low=10 close=18 — low/high not swapped with open")
    # idempotence against the real PK, in memory
    con = sqlite3.connect(":memory:")
    con.execute("""CREATE TABLE candles (ts INTEGER NOT NULL, product_id TEXT NOT NULL,
        granularity INTEGER NOT NULL DEFAULT 3600, open REAL, high REAL, low REAL,
        close REAL, volume REAL, PRIMARY KEY (ts, product_id, granularity))""")
    a = store(con, "BTC-USD", fx); b = store(con, "BTC-USD", fx)
    assert a == 1 and con.execute("SELECT COUNT(*) FROM candles").fetchone()[0] == 1, (a, b)
    print(f"PASS: re-inserting the same bar adds 0 rows (first={a}, total=1) — idempotent")
    # a window that returns nothing must not be read as end-of-history
    assert MAX_EMPTY >= 50, "MAX_EMPTY too small — a real exchange hole would false-stop"
    print(f"PASS: MAX_EMPTY={MAX_EMPTY} windows (~10 days) — a 6.5h hole cannot false-stop")
    print("ALL SELFTESTS PASS")

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--products", default=None)
    ap.add_argument("--sleep", type=float, default=0.25)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    if a.selftest: return _selftest() or 0

    if not os.path.exists(a.db):
        print(f"FATAL: no archive at {a.db} — refusing to create one silently."); return 1
    con = sqlite3.connect(a.db, timeout=60)
    # DELETE, not WAL. WAL needs -shm/-wal sidecars beside the file; readers on
    # other mounts/containers (ORRYCLE) fail to open a WAL db, which is exactly
    # how funding_cde became unreadable on 2026-10-01. One writer here, so WAL
    # buys nothing. The whole point of this run is that ORRYCLE can read it.
    con.execute("PRAGMA journal_mode=DELETE")
    con.execute("PRAGMA busy_timeout=10000")
    con.execute("PRAGMA synchronous=NORMAL")

    if a.products:
        prods = [p.strip() for p in a.products.split(",") if p.strip()]
    else:
        prods = [r[0] for r in con.execute(
            "SELECT DISTINCT product_id FROM candles WHERE granularity=?", (GRAN,))]
    now = int(time.time()) // GRAN * GRAN
    heads = {}
    for p in prods:
        mx = con.execute("SELECT MAX(ts) FROM candles WHERE product_id=? AND granularity=?",
                         (p, GRAN)).fetchone()[0]
        if mx is not None: heads[p] = mx
    prods = [p for p in prods if p in heads]
    worst = min(heads.values()); best = max(heads.values())
    print(f"=== topup_minute: {len(prods)} products")
    print(f"    newest bar on disk: {fm(best)}Z   OLDEST head: {fm(worst)}Z "
          f"({(now-worst)/86400:.1f} days behind)")
    print(f"    target: {fm(now)}Z")
    if a.dry_run:
        for p in sorted(prods, key=lambda x: heads[x])[:12]:
            print(f"      {p:14} head {fm(heads[p])}Z  needs ~{(now-heads[p])//GRAN:,} bars")
        print("    --dry-run: nothing written"); return 0

    added, finished, failed, empty = {}, set(), {}, {}
    cursor = {p: heads[p] + GRAN for p in prods}
    t0 = time.time()
    while len(finished) < len(prods):
        for p in prods:
            if p in finished: continue
            try:
                cur = cursor[p]
                if cur >= now: finished.add(p); continue
                end = min(cur + WINDOW, now)
                rows = fetch_window(p, cur, end)
                if rows is None:
                    failed[p] = failed.get(p, 0) + 1
                    if failed[p] >= 5: finished.add(p)
                    continue
                if not rows:
                    empty[p] = empty.get(p, 0) + 1
                    cursor[p] = end + GRAN          # step past the hole
                    if empty[p] >= MAX_EMPTY: finished.add(p)
                    continue
                empty[p] = 0
                added[p] = added.get(p, 0) + store(con, p, rows)
                con.commit()
                newest = max(c[0] for c in rows)
                cursor[p] = (newest + GRAN) if newest >= cur else (end + GRAN)
            except Exception as e:                  # one product must never kill the run
                failed[p] = failed.get(p, 0) + 1
                if failed[p] >= 5: finished.add(p)
                print(f"    {p}: {type(e).__name__} {e}")
            time.sleep(a.sleep)
        beh = min((cursor[p] for p in prods if p not in finished), default=now)
        print(f"    +{sum(added.values()):,} rows | {len(finished)}/{len(prods)} done | "
              f"frontier {fm(beh)}Z | {time.time()-t0:.0f}s", flush=True)

    # Report the WORST product, not the best. A run that tops up one name and
    # stalls on 40 must not print a healthy-looking summary.
    heads2 = {p: con.execute("SELECT MAX(ts) FROM candles WHERE product_id=? AND granularity=?",
                             (p, GRAN)).fetchone()[0] for p in prods}
    lag = sorted(((now - v) / 3600, k) for k, v in heads2.items() if v)
    print(f"\n  +{sum(added.values()):,} rows in {time.time()-t0:.0f}s")
    print(f"  WORST product now: {lag[-1][1]} {lag[-1][0]:.1f}h behind")
    stale = [(h, k) for h, k in lag if h > 2]
    print(f"  {len(stale)}/{len(prods)} still >2h behind"
          + ("" if not stale else ": " + ", ".join(f"{k}:{h:.0f}h" for h, k in stale[:8])))
    if failed: print(f"  products with errors: {dict(list(failed.items())[:8])}")
    con.close()
    return 0

if __name__ == "__main__":
    sys.exit(main())
