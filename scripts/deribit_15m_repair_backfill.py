#!/usr/bin/env python3
"""
ORDER 159 step 3 one-off remediation: re-download every Deribit 15-minute
bar from 2026-10-01T00:00:00Z to now for the 29 universe.json perps and
replace every row at or after that cutoff.

Why the cutoff is Oct 1 00:00Z and not the real migration point (09:00Z,
ORDER 097): the old deribit_candles_topup.py stored the still-forming bar
every run (fixed separately, same ORDER), so every deribit row ever written
was at some point the forming tail and is suspect. Deribit's own chart
history runs deeper than the migration date for every one of these 29
(BTC/ETH/SOL back to 2022; the rest comfortably past Oct 1), so the whole
Oct1->now span gets replaced with freshly fetched, finished-bar-only
Deribit data rather than trying to decide row-by-row which old ones were
actually fine. Pre-Oct-1 coinbase_intx rows are untouched.

  python3 scripts/deribit_15m_repair_backfill.py                  # all 29
  python3 scripts/deribit_15m_repair_backfill.py --symbols BTC,ETH # subset
  python3 scripts/deribit_15m_repair_backfill.py --dry-run         # fetch + report, no write
"""
import argparse, csv, json, os, sys, time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import deribit_candles_topup as topup  # reuse get(), discover_instruments(), DERIBIT, BAR_S

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
UNIVERSE = os.path.join(REPO, "universe.json")
CANDLES_DIR = os.path.join(REPO, "archive", "coinbase_intx", "candles_intx")
MANIFEST = os.path.join(CANDLES_DIR, "_manifest.json")
FIELDS = topup.FIELDS
CUTOFF_S = int(datetime(2026, 10, 1, 0, 0, 0, tzinfo=timezone.utc).timestamp())
CHUNK_S = 5000 * topup.BAR_S  # 5,000-tick cap per order 159; Deribit's own
                              # limit is observed as 5,001 ticks per call.
SLEEP = 0.2


def fetch_full_range(name, start_s, end_s, safe_until_s):
    """Yield finished bars for [start_s, end_s), inclusive of start_s.

    Unlike topup.fetch_chart (exclusive floor, for incremental appends),
    this is a full rebuild: the bar starting exactly at start_s is wanted.
    Each chunk asserts its first returned tick equals the requested
    start_timestamp, per order 159's explicit check -- a failed assertion
    means Deribit's own history for this instrument does not reach back
    this far, which this function raises so the caller can fall back
    per-asset instead of silently fetching nothing.
    """
    cur = start_s
    guard = 0
    while cur < end_s and guard < 400:
        guard += 1
        nxt = min(cur + CHUNK_S, end_s)
        d = topup.get(f"{topup.DERIBIT}/public/get_tradingview_chart_data?instrument_name={name}"
                      f"&start_timestamp={cur * 1000}&end_timestamp={nxt * 1000}&resolution=15")
        res = (d or {}).get("result") or {}
        ticks = res.get("ticks") or []
        if not ticks:
            raise RuntimeError(f"empty response for start={cur}")
        first_tick_s = ticks[0] // 1000
        if first_tick_s != cur:
            raise AssertionError(f"first tick {first_tick_s} != requested start {cur} "
                                  f"(Deribit history for {name} likely starts later)")
        for i, t_ms in enumerate(ticks):
            t_s = t_ms // 1000
            if t_s < cur or t_s >= nxt:
                continue  # Deribit's end_timestamp is inclusive when it lands
                          # on a bar boundary -- bound by this chunk's own
                          # [cur, nxt) or the next chunk re-fetches this same
                          # tick as its first (asserted) row, duplicating it.
            if t_s + topup.BAR_S > safe_until_s:
                continue  # not closed yet -- never store it
            yield {
                "ts_iso": datetime.fromtimestamp(t_s, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ts_s": t_s,
                "open": res["open"][i], "high": res["high"][i],
                "low": res["low"][i], "close": res["close"][i],
                "volume": res["volume"][i],
            }
        cur = nxt
        time.sleep(SLEEP)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", help="comma-separated universe bases, for testing a subset")
    ap.add_argument("--dry-run", action="store_true", help="fetch and report, write nothing")
    ap.add_argument("--as-of", type=int, default=None, help="test-only: pin 'now'")
    a = ap.parse_args()

    uni = json.load(open(UNIVERSE))["perps"]
    if a.symbols:
        wanted = set(s.strip() for s in a.symbols.split(","))
        uni = [s for s in uni if s in wanted]
    manifest = json.load(open(MANIFEST))
    by_base = topup.discover_instruments()
    time.sleep(1.0)

    now = a.as_of if a.as_of is not None else int(time.time())
    safe_until = now - topup.FINISH_MARGIN_S
    report = []

    for sym in uni:
        base = topup.ALIAS.get(sym, sym)
        pid = f"{base}-PERP"
        name = by_base.get(base)
        fp = os.path.join(CANDLES_DIR, f"{pid}_FIFTEEN_MINUTE.csv")
        if not name:
            report.append({"sym": sym, "status": "not_on_deribit"})
            continue
        if not os.path.exists(fp):
            report.append({"sym": sym, "status": "no_csv"})
            continue

        with open(fp, newline="") as fh:
            old_rows = list(csv.DictReader(fh))
        keep_rows, old_deribit_or_dead = [], []
        for r in old_rows:
            ts_s = int(datetime.fromisoformat(r["ts"].replace("Z", "+00:00")).timestamp())
            (keep_rows if ts_s < CUTOFF_S else old_deribit_or_dead).append(r)
        old_deribit_volume = sum(float(r["volume"]) for r in old_deribit_or_dead if r["venue"] == "deribit")

        start_s = CUTOFF_S
        try:
            new_rows = list(fetch_full_range(name, start_s, now, safe_until))
        except AssertionError as e:
            # Deribit's history doesn't reach CUTOFF_S for this instrument --
            # fall back to keeping the old rows for the unreachable portion
            # instead of guessing. Report it; no silent gap.
            report.append({"sym": sym, "status": "assert_failed", "detail": str(e)})
            continue
        except Exception as e:
            report.append({"sym": sym, "status": "fetch_failed", "detail": str(e)[:200]})
            continue

        if not new_rows:
            report.append({"sym": sym, "status": "no_new_rows"})
            continue

        new_volume = sum(float(r["volume"]) for r in new_rows)
        old_count = len(old_deribit_or_dead)
        new_count = len(new_rows)
        expected_count = (new_rows[-1]["ts_s"] - new_rows[0]["ts_s"]) // topup.BAR_S + 1

        rec = {
            "sym": sym, "status": "ok",
            "old_rows_replaced": old_count, "new_rows": new_count,
            "expected_rows_if_no_gaps": expected_count,
            "missing_bars_after": expected_count - new_count,
            "old_deribit_volume": old_deribit_volume, "new_volume": new_volume,
            "first_new": new_rows[0]["ts_iso"], "last_new": new_rows[-1]["ts_iso"],
        }
        report.append(rec)

        if a.dry_run:
            continue

        with open(fp, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=FIELDS)
            w.writeheader()
            for r in keep_rows:
                w.writerow(r)
            for r in new_rows:
                w.writerow({"product_id": pid, "ts": r["ts_iso"], "open": r["open"],
                            "high": r["high"], "low": r["low"], "close": r["close"],
                            "volume": r["volume"], "granularity": "FIFTEEN_MINUTE",
                            "venue": "deribit"})
        manifest[pid]["rows"] = len(keep_rows) + len(new_rows)
        manifest[pid]["latest"] = new_rows[-1]["ts_iso"]

    if not a.dry_run:
        with open(MANIFEST, "w") as fh:
            json.dump(manifest, fh, indent=2)

    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    sys.exit(main() or 0)
