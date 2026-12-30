#!/usr/bin/env python3
"""MINUTE TOP-UP -> VAULT. Forward-walks Coinbase SPOT 1m OHLCV for the 30-coin
universe into the Vault archive. Self-healing: each run reads MAX(ts) per coin
and fills from there to now, so an unmounted drive or a missed week is a GAP TO
FILL, not data lost -- candles are re-fetchable, unlike funding/OI/mark.

Differs from topup_minute.py (its ancestor) in two ways that matter:
  1. DB is the Vault file, not a Mac-local one. Nothing stages on the Mac.
  2. A coin with NO existing rows is SEEDED from SEED_TS, not dropped.
     topup_minute.py line 121 did `prods = [p for p in prods if p in heads]`,
     which silently skipped any coin with zero history while still reporting
     "28/28 done" -- BNB and HYPE would never have been collected.
"""
import sqlite3, urllib.request, urllib.error, json, time, os, sys, datetime

DB      = "/Volumes/Vault/RegimeData_archive/candles_1m_may2026_to_now/candles_1m_30coin.db"
MOUNT   = "/Volumes/Vault"
API     = "https://api.exchange.coinbase.com"
GRAN    = 60
WINDOW  = 290 * GRAN         # 291 bars < Coinbase's hard 300 cap
RATE    = 0.20               # 5 req/s against a 10 req/s public limit
SEED_TS = 1777939200         # 2026-05-01 00:00Z, for coins with no history

U = """AAVE-USD ADA-USD APT-USD ARB-USD ATOM-USD AVAX-USD BCH-USD BNB-USD BTC-USD
DOGE-USD DOT-USD ENA-USD ETH-USD HBAR-USD HYPE-USD INJ-USD LINK-USD LTC-USD
NEAR-USD ONDO-USD OP-USD PAXG-USD PEPE-USD SHIB-USD SOL-USD SUI-USD UNI-USD
XLM-USD XRP-USD ZEC-USD""".split()

def iso(t): return datetime.datetime.fromtimestamp(t, datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
def log(m): print(f"{iso(int(time.time()))} {m}", flush=True)

def fetch(pid, lo, hi, tries=6):
    url = f"{API}/products/{pid}/candles?granularity={GRAN}&start={iso(lo)}&end={iso(hi)}"
    for a in range(tries):
        try:
            rq = urllib.request.Request(url, headers={"User-Agent": "market-data-collector/1.0"})
            with urllib.request.urlopen(rq, timeout=30) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            if e.code == 404: return []
            if e.code in (429, 500, 502, 503, 504): time.sleep(min(2**a, 30)); continue
            raise
        except Exception:
            time.sleep(min(2**a, 30))
    raise RuntimeError(f"fetch failed {pid} @ {iso(lo)}")

def rows_of(pid, raw):
    # Coinbase Exchange: newest-first [time, LOW, HIGH, open, close, volume]
    return [(c[0], pid, GRAN, c[3], c[2], c[1], c[4], c[5]) for c in raw]

INS = ("INSERT OR IGNORE INTO candles(ts,product_id,granularity,open,high,low,close,volume) "
       "VALUES(?,?,?,?,?,?,?,?)")

def main():
    if not os.path.ismount(MOUNT):
        log(f"SKIP: {MOUNT} not mounted. Candles are re-fetchable; next run fills the gap.")
        return 0
    if not os.path.exists(DB):
        log(f"FATAL: {DB} missing"); return 2

    now = int(time.time()) // GRAN * GRAN
    con = sqlite3.connect(DB, timeout=120)
    con.execute("PRAGMA journal_mode=DELETE")

    heads, seeded = {}, []
    for p in U:
        mx = con.execute("SELECT MAX(ts) FROM candles WHERE product_id=? AND granularity=?",
                         (p, GRAN)).fetchone()[0]
        if mx is None:
            heads[p] = SEED_TS - GRAN; seeded.append(p)     # seed, never drop
        else:
            heads[p] = mx
    if seeded: log(f"seeding {len(seeded)} coin(s) with no history: {', '.join(seeded)}")

    worst = min(heads.values())
    log(f"{len(U)} coins | worst frontier {iso(worst)} ({(now-worst)//3600}h behind) | target {iso(now)}")

    total = 0
    for p in U:
        cur, got = heads[p] + GRAN, 0
        while cur < now:
            nxt = min(cur + WINDOW, now)
            raw = fetch(p, cur, nxt)
            if raw:
                con.executemany(INS, rows_of(p, raw)); got += len(raw)
            cur = nxt
            con.commit()                 # commit per chunk: an unclean unmount
            time.sleep(RATE)             # can strand at most one window
        total += got
        if got: log(f"  {p:10} +{got:>7,}")
    log(f"DONE +{total:,} rows")
    con.close()
    return 0

if __name__ == "__main__":
    sys.exit(main())
