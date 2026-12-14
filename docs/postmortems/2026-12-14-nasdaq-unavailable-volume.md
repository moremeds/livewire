# Missing Nasdaq fields stopped daily recovery

On 2026-12-14 the December 11 fallback probe raised on one null data object and ten
unavailable volumes. None of the eleven symbols had a regular-session minute bar.
Continue to the next source when Nasdaq lacks data or usable volume. Leave the gap
open if no provider has an eligible daily bar.
