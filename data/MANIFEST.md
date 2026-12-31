# Empirical inputs

The source is the supplied public Kenneth R. French [49 Industry Portfolios](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html) daily return panel, staged as `/tmp/sota-data/ff49_daily_2000_2026.csv`. The exact vintage is the staged extract covering 2000-01-03 through 2026-10-30 inclusive. No upstream download timestamp, weighting specification or transformations before staging were supplied. The library link identifies the series family. Use the hashes below to identify these specific bytes.

| File | Observations | Columns | SHA-256 |
|---|---:|---:|---|
| ff49_daily_2000_2026.csv | 6,748 | 50 | b33bf9a4eca813beae2462d85c132370d05588fb1cd495fec8c0e0e8a5021951 |
| [ff49.csv.gz](ff49.csv.gz) | 6,748 | 50 | 7669d89f280866be3adf11494b3d513ef830010a17d441eb26cf6433fa458817 |

Reproduce with `gzip -n -9 -c /tmp/sota-data/ff49_daily_2000_2026.csv > data/ff49.csv.gz`. One header row precedes the observations. The first column is YYYYMMDD. Remaining columns are daily returns in decimal units. The benchmark emits one row per date and industry in source order, with a one-based industry code mapped to the original header. All 330,652 observations are used once, with no imputation or resampling.
