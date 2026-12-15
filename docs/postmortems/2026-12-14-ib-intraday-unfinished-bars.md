# 2026-12-14 — Intraday recovery included open VIX bars

The mini's 13:21 UTC recovery included 62 five-minute and 11 thirty-minute
VIX rows dated December 14, including the bars beginning 13:20 and 13:00.
Neither interval was complete when requested. Append-only catch-up would
retain these values on later runs. Do not count these 73 rows as recovered
history. Exclude the UTC run date before detection and publication, and
recheck the affected session against completed IB history before correction.
