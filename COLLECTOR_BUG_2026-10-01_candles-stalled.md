# INTX candle + funding top-up collecting ZERO, exiting rc=0

Reported by ORRYCLE 2026-10-01T16:19:13Z
Reporter reads this archive; does not own or edit the collector.

## Symptom

The hourly top-up runs, exits **rc=0**, and collects **nothing**. It has been
doing this for ~7 hours. Both halves are affected:

```
funding top-up done: 0 new rows across 264 products
candle  top-up done: 0 new bars, 0 already current, 21 failed
```

Archive frozen at **2026-10-01 09:00Z**. Manifest agrees:
`BTC-PERP {"rows":108264, "latest":"2026-10-01T09:00:00Z"}`
Manifest file itself has not been rewritten since **12:17 local**, consistent
with "nothing collected" across the 13:20, 14:20 and 15:20 runs.

The runner's own freshness assertion is already reporting it correctly:

```
funding newest 2026-10-01 09:00Z  age 6.4h  STALE
candles OLDEST product: AZTEC-PERP age 1082.9h | 151/151 products stale >3h
  BTC-PERP:6h, FIL-PERP:6h, SOL-PERP:6h ...
```

That assertion works. Nothing acts on it — rc stays 0, so launchd sees health.

## The counters do not add up, and that is the lead

151 products attempted. The summary accounts for **21**:

    0 new  +  0 already current  +  21 failed  =  21

**130 products are neither counted nor reported.** They are not erroring, not
reporting "already current", and not returning bars. Whatever path they take
leaves no trace. That silent majority is the bug; the 21 are a side issue.

## What is NOT the cause (checked, ruled out)

- **Not the 09-30 outage.** Funding crashed 8 consecutive runs 16:20Z-23:20Z
  (`funding_topup()` traceback at intx_topup.py:93, `/instruments/{sym}/funding`).
  Candles backfilled afterwards. All 49 bars across that window are present with
  sound prices. Separate, already-healed incident.
- **Not the 21 HTTP 400s.** Chronic, not new — they appear unchanged in earlier
  runs that successfully collected 175 and 86 bars. Same 21 names every time
  (2Z, AEVO, AI, ATH, AXS, AZTEC, BASED1, BIRB, BLUR, BRETT, ESP, KAS, KAT,
  MEME, POPCAT, RED, SAND, SKY, SPX, ZORA, ZRO). Look like delisted instruments.
  Worth suppressing so they stop masking real failures, but they are not this.
- **Not a corrupt manifest.** Parses, 264 products, 151 with rows, values sane.
- **Not low market volume.** Real volume decline exists (BTC-PERP US-open hours:
  09-25 5557 -> 09-29 3933 -> 09-30 1106 BTC/bar) but that is the market, and it
  does not stop collection.

## What to check

1. The code path for a product whose manifest `latest` is a few hours old —
   why does it return without incrementing new/current/failed? Suspect an early
   `continue` or a swallowed exception around the "ask only for what is newer"
   branch.
2. Whether the `start` parameter is being built correctly when the gap is
   small. The 400s show a truncated `...&start=2` in the log — the log line is
   cut, so the actual value is unknown. **Log the full URL** on failure.
3. Funding returning 0 new rows across all 264 with no error at all.

## Possible contribution from my side — disclosed

ORRYCLE added a "fetch now" button on 2026-09-30 that shells
`intx_topup.py --candles --symbols <27 names>`. It has run **19 times**. It has
its own single-flight lock but does **not** coordinate with the hourly daemon,
and the logs show overlapping invocations (15:17:28 and 15:20:04 running
together). If the collector keeps state that two concurrent runs can race, that
is a plausible contributor and the button should be disabled. Say the word and
ORRYCLE will disable it immediately.

## Ask

Make a run that collects nothing exit **non-zero**. The freshness assertion
already detects this; it just does not change the exit code, so an all-day
failure looks identical to health.
