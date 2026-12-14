# A failed Cboe chart request skipped the official CSV

On December 14, 2026, read-only GETs from the Mac mini returned HTTP 403
for all 42 chart histories in the volatility preset. The fetcher left the
symbol on that error, before requesting the daily-price CSV. The mini's
existing daily files ended on November 18 or November 24.

All 42 official CSVs answered. Twenty-seven contained OHLC. Fifteen contained
only `DATE,<symbol>`. Forty ended on December 11; VXIEF and VXUNG ended on
December 3. An HTTP status or a last observation does not establish retirement.

**Rule:** Try the official CSV independently of the chart. If the chart fails,
append only dates after the locked bronze file's last date. Use actual OHLC,
except for the existing SPX/RUT close-only convention on equity sessions.
Reject missing or non-finite new prices; never invent OHLC for the other 13
close-only series. Leave the lane failed when any series remains unfetched.

The read-only comparison found 443 candidate rows for 29 symbols, not 42.
The SPX file repeated Friday's close on Sunday, December 6; it is not an equity
session. The LTV file lacked the April 9, 2025 low, but bronze already held that
date. Neither row is a reason to overwrite history. This probe did not publish.

Regression: `tests/test_fetch_cboe_volatility.py` exercises a rejected chart,
a transient CSV failure, an older incomplete row, a historical hole, and an
atomic append to a temporary Parquet file.
