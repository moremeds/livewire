# Silver kept misdated sessions after the Bronze correction

On 2026-12-14, Apex served 138 daily bars one day early for 49 symbols on revision 134.
Moving the first session forward looked like a shorter history, so Silver kept the old files.
Only eight symbols had Sunday rows. Check every session against the source.

Limit the correction to the affected generation. Verify both hashes and require an exact
one-day mapping of every served row after normal quality trims. Keep all other regressions withheld.
