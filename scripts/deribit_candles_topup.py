#!/usr/bin/env python3
"""
Deribit candle top-up — continues candles_intx/<PID>_FIFTEEN_MINUTE.csv past
the INTX->Deribit migration cutover (2026-10-01 09:00Z, ORDER 097).

The INTX endpoint these files were built from stopped moving at the cutover
(public/get_tradingview_chart_data confirmed: the archive now carries OPEN=
HIGH=LOW=CLOSE at 09:00Z with volume 0.0002 -- a dead print, not a quiet
market). INTX rows are left exactly as they are: this script only APPENDS,
never rewrites, so the outage stays visible in the archive's own history.
New rows get venue="deribit"; everything before the cutover keeps
venue="coinbase_intx".

Scope: the 29 products in universe.json (COLLECTOR's live lane), not the
full 264-product historical archive -- most of those aren't live on Deribit
at all (delisted) and nobody asked to top them up.

Instrument names are discovered at runtime (public/get_instruments), never
hardcoded, and mapped back to the manifest's own <BASE>-PERP key.

ORDER 159 (2026-12-20): a 15-minute bar is only ever written once it has
closed (t_s + 900 <= now, with a FINISH_MARGIN_S safety margin) -- Deribit's
chart endpoint includes the bar still forming as its last tick, and the old
floor check (`t_s <= start_s: continue`) is exclusive only on the START, so
that forming bar was being stored and, because the floor never rewinds,
never refetched. Every run now also rewinds one bar behind the manifest's
own "latest" and, if a deribit row already sits at that slot, drops it
before appending -- so a bar stored while still forming self-heals the next
time this script runs, instead of staying wrong forever.

  python3 scripts/deribit_candles_topup.py                  # all 29
  python3 scripts/deribit_candles_topup.py --symbols BTC,ETH # subset, testing
  python3 scripts/deribit_candles_topup.py --dry-run         # fetch + print, no write
  python3 scripts/deribit_candles_topup.py --as-of 170000000 # test-only: pin "now"
"""
import argparse, csv, json, os, sys, time, urllib.error, urllib.request
from datetime import datetime, timezone

DERIBIT = "https://www.deribit.com/api/v2"
HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
UNIVERSE = os.path.join(REPO, "universe.json")
CANDLES_DIR = os.path.join(REPO, "archive", "coinbase_intx", "candles_intx")
MANIFEST = os.path.join(CANDLES_DIR, "_manifest.json")
FIELDS = ["product_id", "ts", "open", "high", "low", "close", "volume",
          "granularity", "venue"]
SLEEP = 0.2
BAR_S = 15 * 60
FINISH_MARGIN_S = 30  # a bar is "closed" only once t_s + BAR_S + this <= now;
                      # covers clock skew / Deribit finalizing the last tick late.
CHUNK_S = 1000 * BAR_S  # window WIDTH in seconds for 1000 fifteen-minute
                          # bars per call; Deribit did not truncate a 121-bar
                          # (30h) request in testing -- this is a defensive
                          # cap, not an observed venue limit.

ALIAS = {"PEPE": "1000PEPE", "SHIB": "1000SHIB"}


def get(url, retries=4):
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


def deribit_result(path):
    return (get(f"{DERIBIT}{path}") or {}).get("result")


def discover_instruments():
    insts = deribit_result("/public/get_instruments?currency=USDC&kind=future&expired=false") or []
    return {i["instrument_name"].split("_USDC-PERPETUAL")[0]: i["instrument_name"]
            for i in insts if i.get("settlement_period") == "perpetual"}


def fetch_chart(name, start_s, end_s, safe_until_s):
    """Yield {ts_iso, open, high, low, close, volume} forward from start_s, chunked.

    Only yields bars that have fully closed as of safe_until_s -- a bar
    starting at t_s is closed once t_s + BAR_S <= safe_until_s. Deribit's
    last tick in any window is frequently the bar still forming; without
    this filter it gets stored with a close/volume that keeps changing and,
    because the floor only ever advances, is never corrected.

    CORRECTED 2026-12-21 by COLLECTOR (ORDER 161). The floor check used to
    compare every tick against the function's fixed `start_s` ("t_s <=
    start_s"), which only guards the very first chunk. A multi-chunk fetch
    (anything past CHUNK_S/BAR_S = 1000 bars, ~10.4 days -- never exercised
    before this order, since routine top-up runs are well under one chunk)
    re-requests end_timestamp=nxt*1000 as the next chunk's start, and
    Deribit's own end_timestamp is inclusive when it lands on a bar start --
    so that boundary bar comes back as the LAST tick of chunk i and the
    FIRST tick of chunk i+1, and the stale start_s check let both through.
    Measured live backfilling BNB/HYPE 2026-10-01->now (8 chunks each): one
    exact-duplicate row at every one of the 7 internal boundaries, same
    bug class ORDER 159 already fixed once in the separate one-off
    deribit_15m_repair_backfill.py -- this function needed the same fix,
    just never got exercised across a chunk boundary until now. Tracking
    the last yielded ts (a running floor) instead of the fixed start_s
    closes it for every future multi-chunk backfill, not just this one.
    """
    cur = start_s
    last_s = start_s
    guard = 0
    while cur < end_s and guard < 200:
        guard += 1
        nxt = min(cur + CHUNK_S, end_s)
        d = get(f"{DERIBIT}{'/public/get_tradingview_chart_data'}?instrument_name={name}"
                f"&start_timestamp={cur*1000}&end_timestamp={nxt*1000}&resolution=15")
        res = (d or {}).get("result") or {}
        ticks = res.get("ticks") or []
        for i, t_ms in enumerate(ticks):
            t_s = t_ms // 1000
            if t_s <= last_s:
                continue  # floor is exclusive, like intx_topup's convention,
                          # and now tracks every chunk boundary, not just the first
            if t_s + BAR_S > safe_until_s:
                continue  # bar not closed yet -- never store it
            last_s = t_s
            yield {
                "ts_iso": datetime.fromtimestamp(t_s, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ts_s": t_s,
                "open": res["open"][i], "high": res["high"][i],
                "low": res["low"][i], "close": res["close"][i],
                "volume": res["volume"][i],
            }
        cur = nxt
        time.sleep(SLEEP)


def _last_line(fp):
    """Return (content_without_line_ending, trim_to) for fp's last line.

    csv.writer's default dialect terminates lines with "\\r\\n" regardless of
    platform (newline="" was used on write to stop Python doubling that up),
    so this must not assume a bare "\\n" terminator -- splitlines() handles
    "\\r\\n", "\\n" and a missing trailing terminator uniformly.
    """
    with open(fp, "rb") as fh:
        fh.seek(0, os.SEEK_END)
        size = fh.tell()
        if size < 2:
            return None, size
        back = min(size, 4096)
        fh.seek(-back, os.SEEK_END)
        tail = fh.read(back)
    lines = tail.splitlines(keepends=True)
    if not lines:
        return None, size
    last = lines[-1]
    trim_to = size - len(last)
    return last.rstrip(b"\r\n"), trim_to


def heal_candidate(fp, meta):
    """Return (fetch_floor_s, is_heal_candidate).

    The manifest's own "latest" is the START timestamp of the last row ever
    written. That row may have been stored before this fix existed, while
    its bar was still forming. If the last line on disk is a deribit row at
    exactly that slot, the fetch floor rewinds one bar behind it so the
    refetch below re-requests that same slot. Nothing is removed from the
    file here -- only once the refetch actually returns a replacement for
    that exact slot does the caller truncate and rewrite it, so a bar that
    genuinely still hasn't closed is left alone rather than deleted and not
    replaced.
    """
    latest_s = int(datetime.fromisoformat(meta["latest"].replace("Z", "+00:00")).timestamp())
    content, _ = _last_line(fp)
    if content is None:
        return latest_s, False
    cols = content.decode().split(",")
    if len(cols) != len(FIELDS):
        return latest_s, False  # not a data row we recognize -- don't touch it
    last_ts_s = int(datetime.fromisoformat(cols[1].replace("Z", "+00:00")).timestamp())
    if cols[8] != "deribit" or last_ts_s != latest_s:
        return latest_s, False  # last row isn't the slot "latest" claims
    return latest_s - BAR_S, True


def truncate_last_line(fp):
    """Drop the final data line (and its trailing newline) from fp in place."""
    _, trim_to = _last_line(fp)
    with open(fp, "r+b") as fh:
        fh.truncate(trim_to)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", help="comma-separated universe bases, for testing a subset")
    ap.add_argument("--dry-run", action="store_true", help="fetch and print, write nothing")
    ap.add_argument("--as-of", type=int, default=None,
                    help="test-only: pin 'now' to this unix timestamp instead of time.time()")
    a = ap.parse_args()

    uni = json.load(open(UNIVERSE))["perps"]
    if a.symbols:
        wanted = set(s.strip() for s in a.symbols.split(","))
        uni = [s for s in uni if s in wanted]
    manifest = json.load(open(MANIFEST))
    by_base = discover_instruments()
    time.sleep(1.0)  # get_instruments is 1 req/s; let it clear before the chart calls

    now = a.as_of if a.as_of is not None else int(time.time())
    safe_until = now - FINISH_MARGIN_S
    written, skipped, failed, not_on_deribit, healed = [], [], [], [], []

    for sym in uni:
        base = ALIAS.get(sym, sym)
        pid = f"{base}-PERP"
        name = by_base.get(base)
        if not name:
            not_on_deribit.append(sym)
            continue
        meta = manifest.get(pid)
        if not meta or not meta.get("latest"):
            failed.append((sym, "no manifest floor -- not this script's job to backfill from scratch"))
            continue

        fp = os.path.join(CANDLES_DIR, f"{pid}_FIFTEEN_MINUTE.csv")
        floor_s, is_heal_candidate = heal_candidate(fp, meta)

        if floor_s + BAR_S > safe_until and not is_heal_candidate:
            skipped.append(sym)
            continue

        try:
            new_rows = list(fetch_chart(name, floor_s, now, safe_until))
        except Exception as e:
            failed.append((sym, str(e)[:160]))
            continue

        if not new_rows:
            # Covers both the ordinary "nothing new yet" case and a heal
            # candidate whose bar genuinely hasn't closed as of `now` --
            # either way the file is untouched, nothing to lose.
            skipped.append(sym)
            continue

        did_heal = is_heal_candidate and new_rows[0]["ts_s"] == floor_s + BAR_S
        if a.dry_run:
            tag = "[DRY HEAL]" if did_heal else "[DRY]"
            print(f"{tag} {sym:<8}{pid:<14}{name:<24} +{len(new_rows)} bars "
                  f"{new_rows[0]['ts_iso']} -> {new_rows[-1]['ts_iso']}")
            written.append(sym)
            continue

        if did_heal:
            truncate_last_line(fp)
        with open(fp, "a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=FIELDS)
            for r in new_rows:
                w.writerow({"product_id": pid, "ts": r["ts_iso"], "open": r["open"],
                            "high": r["high"], "low": r["low"], "close": r["close"],
                            "volume": r["volume"], "granularity": "FIFTEEN_MINUTE",
                            "venue": "deribit"})
        prior_rows = manifest[pid].get("rows", 0) - (1 if did_heal else 0)
        manifest[pid]["rows"] = prior_rows + len(new_rows)
        manifest[pid]["latest"] = new_rows[-1]["ts_iso"]
        written.append(sym)
        if did_heal:
            healed.append((sym, new_rows[0]["ts_iso"]))
        tag = "HEAL+" if did_heal else "     "
        print(f"  {tag}{sym:<8}{pid:<14}{name:<24} +{len(new_rows)} bars "
              f"{new_rows[0]['ts_iso']} -> {new_rows[-1]['ts_iso']}")

    if not a.dry_run and written:
        with open(MANIFEST, "w") as fh:
            json.dump(manifest, fh, indent=2)

    print(f"\ndone: {len(written)} updated ({len(healed)} healed a stale bar), "
          f"{len(skipped)} already current, "
          f"{len(not_on_deribit)} not on Deribit roster ({not_on_deribit}), "
          f"{len(failed)} failed = {len(uni)} attempted")
    for sym, ts in healed:
        print(f"  HEALED {sym}: replaced stale bar at {ts}")
    for sym, err in failed:
        print(f"  FAILED {sym}: {err}")


if __name__ == "__main__":
    sys.exit(main() or 0)
