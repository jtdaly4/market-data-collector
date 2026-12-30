#!/usr/bin/env python3
"""
COINBASE DERIVATIVES (CDE) PERP COLLECTOR — the US venue, hourly funding + mark.

WHY THIS EXISTS: on 2026-10-01 at 09:00Z Coinbase INTERNATIONAL halted — all 131
perps went trading_state=PAUSED and the venue stopped publishing. Our INTX
funding and 15-min archive froze at 09:00Z with nothing to fetch, because the
data was never produced. Meanwhile the SAME underlyings kept trading on Coinbase
DERIVATIVES (venue `cde`), the US CFTC-regulated exchange, with an hourly funding
rate. This keeps a heartbeat on the perp series through an International outage.

It is also the only domestically tradable perp venue (29 contracts incl. five
index perps: US 500, TECH, CHINA, AI, DFNSE).

WHAT IT WRITES — a SEPARATE file, deliberately:
    ~/RegimeData/funding/funding_cde.db   table funding_cde

NOT into funding_intx.db. That table has NO primary key and no unique
constraint; writing a second venue's rows beside it, distinguished only by a
`venue` column, means any reader that forgets to filter mixes two venues
silently. That is the boundary-differencing trap. Separate file, separate table.

FORWARD-ONLY. This endpoint serves the CURRENT funding/mark only — there is no
history endpoint. A missed hour cannot be refetched. Absence stays absence; we
never interpolate.

Keyless public market endpoint. Read-only against the venue. Stdlib only.

    python3 collect_cde.py            # one sweep, append new hours
    python3 collect_cde.py --dry-run  # fetch and report, write nothing
"""
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

# NOT ?contract_expiry_type=PERPETUAL — that filter returns the 131 Coinbase
# INTERNATIONAL products (venue "neptune", *-PERP-INTX), which is the halted
# non-US venue. Domestic CDE perps are legally EXPIRING contracts (expiry 2030 or
# 2089) that carry a funding_interval. Select on the SIGNATURE (venue cde +
# funding) not on the label; selecting on the label is what produced 131 wrong
# rows on the first run of this file, 2026-10-01.
API = ("https://api.coinbase.com/api/v3/brokerage/market/products"
       "?product_type=FUTURE&limit=500")
VENUE_MATCH = "cde"
DB = os.path.expanduser("~/RegimeData/funding/funding_cde.db")
UA = {"User-Agent": "coinland-collector/1.0", "Accept": "application/json"}

DDL = """
CREATE TABLE IF NOT EXISTS funding_cde (
  product_id   TEXT    NOT NULL,
  root_unit    TEXT,
  ts           INTEGER NOT NULL,   -- funding_time, epoch seconds UTC
  ts_iso       TEXT    NOT NULL,
  funding_rate REAL,
  mark_price   REAL,               -- `price` (last trade)
  index_price  REAL,
  open_interest REAL,
  contract_size REAL,
  volume_24h   REAL,
  non_crypto   INTEGER,            -- 1 = index perp (US 500, TECH, ...)
  venue        TEXT    NOT NULL DEFAULT 'coinbase_cde',
  PRIMARY KEY (product_id, ts)     -- real constraint, unlike funding_intx
);
CREATE INDEX IF NOT EXISTS ix_cde_ts ON funding_cde(ts);
CREATE INDEX IF NOT EXISTS ix_cde_prod_ts ON funding_cde(product_id, ts);
"""


def get(url, retries=4):
    last = None
    for a in range(retries):
        try:
            with urllib.request.urlopen(
                    urllib.request.Request(url, headers=UA), timeout=25) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            body = e.read().decode()[:200]
            if e.code == 429:
                time.sleep(2 ** a)
                last = f"429 {body}"
                continue
            raise RuntimeError(f"HTTP {e.code} :: {body}")
        except Exception as e:
            last = f"{type(e).__name__}: {e}"
            time.sleep(1 + a)
    raise RuntimeError(f"failed after {retries} tries :: {last}")


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def to_epoch(iso):
    if not iso:
        return None
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp())


def main():
    dry = "--dry-run" in sys.argv
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    products = get(API).get("products", [])
    rows, skipped = [], 0
    for p in products:
        f = p.get("future_product_details") or {}
        # A CDE perp is identified by carrying a funding_interval. No funding
        # interval means it is an ordinary expiring future, not a perp.
        if not f.get("funding_interval"):
            continue
        if (f.get("venue") or "").lower() != VENUE_MATCH:
            continue          # exclude International; this collector is US/CDE only
        ts = to_epoch(f.get("funding_time"))
        if ts is None:
            skipped += 1          # no funding stamp -> cannot key the row
            continue
        rows.append((
            p.get("product_id"), f.get("contract_root_unit"), ts,
            datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            num(f.get("funding_rate")), num(p.get("price")),
            num(f.get("index_price")), num(f.get("open_interest")),
            num(f.get("contract_size")), num(p.get("volume_24h")),
            1 if f.get("non_crypto") else 0, "coinbase_cde",
        ))

    print(f"=== {stamp} CDE sweep: {len(rows)} perps"
          + (f", {skipped} skipped (no funding_time)" if skipped else ""))
    if not rows:
        print("  NO PERPS RETURNED — treat as a fault, not as zero. Not writing.")
        return 1

    if dry:
        for r in sorted(rows, key=lambda x: -(x[9] or 0))[:5]:
            print(f"  {r[0]:<18} {r[1]:<6} {r[3]}  rate={r[4]}  mark={r[5]}")
        print("  --dry-run: nothing written")
        return 0

    os.makedirs(os.path.dirname(DB), exist_ok=True)
    con = sqlite3.connect(DB, timeout=30)
    # journal_mode DELETE, not WAL, deliberately. WAL needs -shm/-wal sidecars
    # beside the file; any reader that cannot write next to the db, or that sees a
    # different mount (ORRYCLE has container paths like ~/mnt/... in its tree),
    # fails to open a WAL database. Every other store in this estate is DELETE —
    # matching it removes a whole class of reader failure. One writer, hourly, so
    # WAL buys nothing here. Changed 2026-10-01 after ORRYCLE could not read it.
    con.execute("PRAGMA journal_mode=DELETE")
    con.execute("PRAGMA busy_timeout=5000")
    con.executescript(DDL)
    before = con.execute("SELECT COUNT(*) FROM funding_cde").fetchone()[0]
    # INSERT OR IGNORE is meaningful here: (product_id, ts) IS a real PK, so a
    # re-run inside the same funding hour is a genuine no-op.
    con.executemany(
        "INSERT OR IGNORE INTO funding_cde (product_id, root_unit, ts, ts_iso,"
        " funding_rate, mark_price, index_price, open_interest, contract_size,"
        " volume_24h, non_crypto, venue) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    con.commit()
    after = con.execute("SELECT COUNT(*) FROM funding_cde").fetchone()[0]
    newest = con.execute("SELECT MAX(ts_iso) FROM funding_cde").fetchone()[0]
    prods = con.execute("SELECT COUNT(DISTINCT product_id) FROM funding_cde").fetchone()[0]
    con.close()

    print(f"  +{after - before} new rows  (total {after}, {prods} products)")
    print(f"  newest funding hour: {newest}")
    # Report the WORST cell, not the best: if this hour added nothing while the
    # funding hour has advanced, something is wrong and should be visible.
    if after == before:
        print("  NOTE: 0 new rows — expected only if re-run inside the same"
              " funding hour. Otherwise investigate.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
