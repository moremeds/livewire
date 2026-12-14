# 2026-12-14 — Massive daily windows crossed New York midnight

On the production mini the Dec 7–11 day files held 63,398 rows. Their
02:00 UTC labels became 21:00 on the prior day in New York. Monday became
Sunday. The stock REST daily endpoint showed the same shift. On Dec 11,
12,036 of 12,049 minute-traded symbols matched that day's daily OHLC under
Dec 10. One other file (DIA) was unreadable. Counts use encoded paths.

Use the UTC date of daily aggregate labels, not the local date of an
intraday event. Check against the requested partition at ingestion and on
replay: cached normalized files bypass the timestamp converter. Replaying
through an ordinary date-keyed merge cannot remove the stale Sunday row.
Keep the original data, compare source prices and preserve unrelated rows
before replacing any history. Rebuild dependent Silver and catalog artifacts
only after verifying the published Bronze dates.
