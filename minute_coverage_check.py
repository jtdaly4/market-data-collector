#!/usr/bin/env python3
"""MINUTE COVERAGE + INTEGRITY CHECK.

Why this exists: every health file in the estate watches FRESHNESS, and
freshness is meaningless when nothing is writing -- there is no feed to go
stale. That blind spot is how candles_1m.db sat frozen for 55 days and how a
corrupt archive read as healthy for three months.

So this check measures the ARCHIVE ITSELF, not any collector:
  * per-coin frontier vs now          -- catches "nobody is writing"
  * per-coin 24h bar count vs its own -- catches "writing, but thin/partial"
    90-day median
  * PRAGMA quick_check                -- catches "fresh but corrupt"

It is built so it CAN fail. Unreadable, unmounted or missing all read RED:
"I cannot see the data" must never render as "the data is fine."
Exit 0 = GREEN, 1 = AMBER, 2 = RED.
"""
import sqlite3, json, os, sys, time, datetime, statistics

DB     = "/Volumes/Vault/RegimeData_archive/candles_1m_may2026_to_now/candles_1m_30coin.db"
MOUNT  = "/Volumes/Vault"
OUT    = os.path.expanduser("~/RegimeData/feeds/minute_coverage.json")
GRAN   = 60
UNIVERSE = """AAVE-USD ADA-USD APT-USD ARB-USD ATOM-USD AVAX-USD BCH-USD BNB-USD BTC-USD
DOGE-USD DOT-USD ENA-USD ETH-USD HBAR-USD HYPE-USD INJ-USD LINK-USD LTC-USD
NEAR-USD ONDO-USD OP-USD PAXG-USD PEPE-USD SHIB-USD SOL-USD SUI-USD UNI-USD
XLM-USD XRP-USD ZEC-USD""".split()
STALE_AMBER_H, STALE_RED_H = 3, 12
THIN_FRAC = 0.40          # 24h count below 40% of own median -> thin

def iso(t): return datetime.datetime.fromtimestamp(t, datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

def emit(status, detail, coins=None):
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    rep = {"checked_at": iso(int(time.time())), "status": status,
           "detail": detail, "db": DB, "coins": coins or []}
    tmp = OUT + ".tmp"
    with open(tmp, "w") as f: json.dump(rep, f, indent=1)
    os.replace(tmp, OUT)                      # atomic
    print(json.dumps({"status": status, "detail": detail}, indent=1))
    return {"GREEN": 0, "AMBER": 1, "RED": 2}[status]

def main():
    if not os.path.ismount(MOUNT):
        return emit("RED", f"{MOUNT} not mounted - coverage UNVERIFIABLE")
    if not os.path.exists(DB):
        return emit("RED", f"{DB} missing")

    now = int(time.time())
    try:
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
        if "--integrity" in sys.argv:
            # quick_check reads the whole file: ~15 min on a 1 GB file over USB,
            # far too slow for the hourly pass and it would hold a read lock
            # across the top-up. Run it on a DAILY schedule instead.
            q = con.execute("PRAGMA quick_check").fetchone()[0]
            if q != "ok":
                return emit("RED", f"quick_check failed: {q[:200]}")
        # Per-coin index seeks on idx_candles_pid(product_id, granularity, ts)
        # rather than one GROUP BY scan of all 8.5M rows.
        rows = []
        for pid in UNIVERSE:
            mx = con.execute("SELECT MAX(ts) FROM candles WHERE product_id=? AND granularity=?",
                             (pid, GRAN)).fetchone()[0]
            if mx is None:
                rows.append((pid, None, 0, 0)); continue
            last24 = con.execute("SELECT COUNT(*) FROM candles WHERE product_id=? AND granularity=? AND ts>=?",
                                 (pid, GRAN, now - 86400)).fetchone()[0]
            total  = con.execute("SELECT COUNT(*) FROM candles WHERE product_id=? AND granularity=?",
                                 (pid, GRAN)).fetchone()[0]
            rows.append((pid, mx, last24, total))
    except Exception as e:
        return emit("RED", f"cannot read archive: {e}")

    if not rows:
        return emit("RED", "archive holds no 1-minute rows at all")

    missing = [r[0] for r in rows if r[1] is None]
    if missing:
        return emit("RED", f"{len(missing)} universe coin(s) absent from archive: {', '.join(missing)}")

    coins, worst = [], 0.0
    for pid, mx, last24, total in rows:
        behind = (now - mx) / 3600.0
        worst = max(worst, behind)
        median_day = total / max((mx - 1777939200) / 86400.0, 1)
        thin = last24 < THIN_FRAC * median_day
        coins.append({"coin": pid, "frontier": iso(mx), "hours_behind": round(behind, 2),
                      "bars_24h": last24, "typical_day": int(median_day), "thin": thin})

    coins.sort(key=lambda c: -c["hours_behind"])
    stale = [c for c in coins if c["hours_behind"] >= STALE_AMBER_H]
    red   = [c for c in coins if c["hours_behind"] >= STALE_RED_H]
    thin  = [c for c in coins if c["thin"] and c["hours_behind"] < STALE_AMBER_H]

    if red:
        return emit("RED", f"{len(red)}/{len(coins)} coin(s) >={STALE_RED_H}h behind "
                           f"(worst {coins[0]['coin']} {worst:.1f}h)", coins)
    if stale or thin:
        return emit("AMBER", f"{len(stale)} stale >={STALE_AMBER_H}h, {len(thin)} thin "
                             f"(worst {coins[0]['coin']} {worst:.1f}h)", coins)
    return emit("GREEN", f"{len(coins)} coins current, worst {worst:.2f}h behind", coins)

if __name__ == "__main__":
    sys.exit(main())
