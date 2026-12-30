#!/usr/bin/env python3
"""
INTX top-up — incremental continuation of the 2026-08-11 one-shot archive.

The archive (264 perps: funding -> RegimeData/funding/funding_intx.db,
15-min candles -> archive/coinbase_intx/candles_intx/) was built as a single
backward-walking pull and never re-run. Its own docstrings claim the funding
endpoint is IP-geoblocked from the US. Tested live 2026-08-19: FALSE, both
endpoints answer current data from this machine with no geoblock. So the
archive has been frozen for no real reason since 08-11 while every day of
history since then was simply never fetched.

This script does NOT re-walk full history. For each product it reads the
newest row already on disk and asks the API only for what's newer, using the
same page shapes already proven by scripts/intx_funding_pull.py and
scripts/intx_candles_pull.py. Safe to run repeatedly and as a recurring job.

IDEMPOTENCE — corrected 2026-09-22. This used to say "dedupes on primary key".
funding_intx HAS NO PRIMARY KEY and no unique constraint (only plain indexes on
(product_id, ts) and (ts)), so INSERT OR IGNORE ignores nothing. Re-runs are
safe ONLY because each product requests rows strictly newer than its own floor
(MAX(ts) at start). Measured 2026-09-22: 0 duplicate (product_id, ts) keys over
3,025,084 rows. TWO OVERLAPPING RUNS COULD DUPLICATE ROWS — the launchd job is
hourly and a run takes ~10 min, so this has not happened, but nothing prevents it.

  python3 scripts/intx_topup.py --funding
  python3 scripts/intx_topup.py --candles
  python3 scripts/intx_topup.py --funding --candles   # both
"""
import argparse, csv, json, os, sqlite3, sys, time, urllib.error, urllib.request
from datetime import datetime, timedelta, timezone

BASE = "https://api.international.coinbase.com/api/v1"
SLEEP = 0.15
FUNDING_DB = os.path.expanduser("~/RegimeData/funding/funding_intx.db")
HERE = os.path.dirname(os.path.abspath(__file__))
CANDLES_DIR = os.path.join(os.path.dirname(HERE), "archive", "coinbase_intx", "candles_intx")
MANIFEST = os.path.join(CANDLES_DIR, "_manifest.json")


def get(url, retries=4):
    last = None
    for a in range(retries):
        req = urllib.request.Request(url, headers={"User-Agent": "daedalus-collector/1.0",
                                                     "Accept": "application/json"})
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


def rows_of(p):
    if isinstance(p, list):
        return p
    if isinstance(p, dict):
        for k in ("results", "aggregations", "candles", "data", "items"):
            v = p.get(k)
            if isinstance(v, list):
                return v
    return []


def to_epoch(iso):
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp())


# ---------------------------------------------------------------- funding --

def funding_topup():
    if not os.path.exists(FUNDING_DB):
        print(f"NO DB at {FUNDING_DB} — nothing to top up against."); return
    conn = sqlite3.connect(FUNDING_DB)
    conn.execute("""CREATE TABLE IF NOT EXISTS funding_intx (
        product_id TEXT, instrument_id TEXT, ts INTEGER, ts_iso TEXT,
        funding_rate REAL, funding_annualized REAL, mark_price REAL, venue TEXT,
        PRIMARY KEY (product_id, ts))""")
    last_ts = dict(conn.execute("SELECT product_id, MAX(ts) FROM funding_intx GROUP BY product_id"))
    products = sorted(last_ts.keys())
    print(f"funding top-up: {len(products)} products known, newest run each to caught-up")

    total_new = 0
    for i, sym in enumerate(products, 1):
        floor_ts = last_ts[sym] or 0
        offset, new_rows, stop = 0, [], False
        while not stop:
            d = get(f"{BASE}/instruments/{sym}/funding?result_limit=100&result_offset={offset}")
            page = rows_of(d)
            if not page:
                break
            got_new_this_page = 0
            for r in page:
                et = r.get("event_time")
                if not et:
                    continue
                ts = to_epoch(et)
                if ts <= floor_ts:
                    stop = True
                    continue
                fr = r.get("funding_rate"); mp = r.get("mark_price")
                new_rows.append((sym, r.get("instrument_id"), ts, et,
                                  float(fr) if fr not in (None, "") else None,
                                  None,
                                  float(mp) if mp not in (None, "") else None,
                                  "coinbase_intx"))
                got_new_this_page += 1
            if got_new_this_page == 0 or len(page) < 100:
                break
            offset += 100
            time.sleep(SLEEP)
        if new_rows:
            conn.executemany(
                """INSERT OR IGNORE INTO funding_intx
                   (product_id, instrument_id, ts, ts_iso, funding_rate,
                    funding_annualized, mark_price, venue)
                   VALUES (?,?,?,?,?,?,?,?)""", new_rows)
            conn.commit()
            total_new += len(new_rows)
            print(f"  [{i}/{len(products)}] {sym:20s} +{len(new_rows)} rows")
        time.sleep(SLEEP)
    print(f"\nfunding top-up done: {total_new} new rows across {len(products)} products")
    conn.close()


# ----------------------------------------------------------------- candles --

def fetch_window_paginated(sym, floor_iso, now_dt, fmt):
    """Collect every 15-min bar after floor_iso, in FORWARD chunks.

    VENUE CHANGE, 2026-10-01. This used to request [floor, now] in one go and
    walk `end` backward, relying on the API truncating to the newest 300 rows.
    The API no longer truncates — it REJECTS the request:

        HTTP 400 {"title":"Requested range too large: 4330 candles
                  exceeds max of 300","error":"INVALID_PARAMETER"}

    So any product more than 300 candles (75h) behind failed outright, which is
    why 21 products failed and 0 bars were collected for days. The fix is to
    ask for bounded windows and step FORWARD, never to depend on truncation.

    CHUNK is 290 candles, not 300: the venue counts the range inclusively and a
    boundary candle can tip an exactly-300 request over the cap.
    """
    CHUNK = 290 * 15 * 60          # 290 fifteen-minute candles, in seconds
    collected = {}
    cur = datetime.fromisoformat(floor_iso.replace("Z", "+00:00"))
    guard = 0
    while cur < now_dt and guard < 500:
        guard += 1
        nxt = min(cur + timedelta(seconds=CHUNK), now_dt)
        d = get(f"{BASE}/instruments/{sym}/candles?granularity=FIFTEEN_MINUTE"
                f"&start={(cur + timedelta(seconds=1)).strftime(fmt)}"
                f"&end={nxt.strftime(fmt)}")
        for r in rows_of(d):
            ts = r.get("start")
            if ts and ts > floor_iso:
                collected[ts] = r
        cur = nxt
        time.sleep(SLEEP)
    return collected


def candles_topup(floor_manifest_path=None, only_symbols=None):
    if not os.path.exists(MANIFEST):
        print(f"NO MANIFEST at {MANIFEST}"); return
    manifest = json.load(open(MANIFEST))
    # floors: prefer an explicit pre-topup manifest (so a partially-truncated
    # prior run doesn't get treated as "already caught up"); else use current.
    floors = json.load(open(floor_manifest_path)) if floor_manifest_path else manifest
    active = {k: v for k, v in floors.items() if v.get("rows", 0) > 0}
    if only_symbols:
        active = {k: v for k, v in active.items() if k in only_symbols}
    print(f"candle top-up: {len(active)} products, paginated to true floor")

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    total_new = 0
    skipped_current = 0
    failed = []
    written = []
    for i, (sym, meta) in enumerate(sorted(active.items()), 1):
        floor_iso = meta["latest"]
        # ALREADY CURRENT -> start would equal end, and the venue 400s
        # ("Start must be before end"). Caught 2026-08-20 when the first
        # scheduled run died on 1000MOG-PERP and skipped everything after it.
        try:
            if datetime.fromisoformat(floor_iso.replace("Z", "+00:00")) >= now:
                skipped_current += 1
                continue
        except ValueError:
            pass
        fp = os.path.join(CANDLES_DIR, f"{sym}_FIFTEEN_MINUTE.csv")
        # load whatever's already on disk (may include a partial prior top-up)
        existing = {}
        if os.path.exists(fp):
            with open(fp, newline="") as fh:
                for row in csv.DictReader(fh):
                    existing[row["ts"]] = row

        try:
            new_batch = fetch_window_paginated(sym, floor_iso, now, fmt)
        except Exception as e:
            # A DEAD PRODUCT MUST NOT TAKE THE SWEEP WITH IT. Delisted or
            # misbehaving names are expected; losing the other 150 is not.
            failed.append((sym, str(e)[:120]))
            continue
        added = 0
        for ts, r in new_batch.items():
            if ts in existing:
                continue
            existing[ts] = {"product_id": sym, "ts": ts,
                             "open": r.get("open"), "high": r.get("high"),
                             "low": r.get("low"), "close": r.get("close"),
                             "volume": r.get("volume"),
                             "granularity": "FIFTEEN_MINUTE", "venue": "coinbase_intx"}
            added += 1

        if added:
            all_rows = sorted(existing.values(), key=lambda x: x["ts"])
            fields = ["product_id", "ts", "open", "high", "low", "close",
                      "volume", "granularity", "venue"]
            with open(fp, "w", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=fields)
                w.writeheader(); w.writerows(all_rows)
            manifest[sym]["rows"] = len(all_rows)
            manifest[sym]["latest"] = all_rows[-1]["ts"]
            manifest[sym]["earliest"] = all_rows[0]["ts"]
            total_new += added
            written.append(sym)
            print(f"  [{i}/{len(active)}] {sym:20s} +{added} bars, "
                  f"now {len(all_rows)} total -> {all_rows[-1]['ts']}")
        time.sleep(SLEEP)

    with open(MANIFEST, "w") as fh:
        json.dump(manifest, fh, indent=2)
    # ACCOUNT FOR EVERY PRODUCT. ORRYCLE 2026-10-01: 151 attempted, summary
    # named 21, so 130 left no trace at all and a full day of frozen archive
    # looked like health. A product that fetched and legitimately got nothing new
    # is NOT the same as one that errored, and neither is "already current" —
    # print all four buckets so the counts add up to the roster.
    nothing_new = len(active) - len(written) - skipped_current - len(failed)
    print(f"\ncandle top-up done: {total_new} new bars across {len(written)} products")
    print(f"  accounting: {len(written)} updated + {skipped_current} already current"
          f" + {nothing_new} fetched-but-no-new-bars + {len(failed)} failed"
          f" = {len(active)} attempted")
    for sym, err in failed:
        print(f"  FAILED {sym}: {err}")
    # EXIT CODE. A run that collects nothing is only healthy if the VENUE has
    # nothing newer to give. If every product errored, or the roster is wholly
    # unaccounted for, that is a fault and must not exit 0 — that is exactly how
    # 2026-10-01 stayed invisible to launchd for seven hours.
    if failed and len(failed) == len(active):
        print("  FAULT: every product failed — exiting non-zero")
        globals()["_FAULT"] = True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--funding", action="store_true")
    ap.add_argument("--candles", action="store_true")
    ap.add_argument("--floor-manifest", help="pre-topup manifest.json to use as the true floor")
    ap.add_argument("--symbols", help="comma-separated, for testing a subset")
    a = ap.parse_args()
    if not (a.funding or a.candles):
        ap.print_help(); return
    if a.funding:
        funding_topup()
    if a.candles:
        syms = set(s.strip() for s in a.symbols.split(",")) if a.symbols else None
        candles_topup(a.floor_manifest, syms)
    if globals().get("_FAULT"):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
