Machine: Spark container 4 CPU / 6 GB (4 GB heap), Spark 4.1.2 `local[4]`; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).

| variant | files | size MB | avg file MB | write s | adwoa_90d: s / MB in files read / files / M rows scanned | promo_2h: s / MB in files read / files / M rows scanned | full_scan: s / MB in files read / files / M rows scanned |
|---|---|---|---|---|---|---|---|
| raw_exports | 186 | 537 | 2.89 | - | 3.42 / 537 / 186 / 16.0 | 0.74 / 537 / 186 / 0.7 | 3.08 / 537 / 186 / 31.6 |
| months_zstd_sorted_128mb | 11 | 499 | 45.4 | 136.1 | 1.53 / 259 / 6 / 16.3 | 0.29 / 78 / 1 / 4.9 | 0.79 / 499 / 11 / 31.6 |
| days_zstd_sorted_128mb | 188 | 472 | 2.5 | 138.6 | 1.83 / 240 / 93 / 16.0 | 0.15 / 3 / 1 / 0.3 | 1.38 / 472 / 188 / 31.6 |
| unpartitioned_zstd_sorted_128mb | 5 | 503 | 100.5 | 137.7 | 1.49 / 283 / 3 / 17.8 | 0.42 / 110 / 1 / 6.9 | 0.83 / 503 / 5 / 31.6 |
| months_zstd_unsorted_128mb | 7 | 503 | 71.8 | 95.3 | 1.65 / 260 / 4 / 16.3 | 0.3 / 78 / 1 / 4.9 | 0.89 / 503 / 7 / 31.6 |
| months_snappy_sorted_128mb | 12 | 699 | 58.3 | 135.3 | 1.41 / 362 / 7 / 16.3 | 0.3 / 109 / 1 / 4.9 | 1.02 / 699 / 12 / 31.6 |
| months_gzip_sorted_128mb | 11 | 493 | 44.8 | 153.5 | 1.36 / 255 / 6 / 16.3 | 0.34 / 77 / 1 / 4.9 | 0.77 / 493 / 11 / 31.6 |
| days_zstd_unsorted_8mb | 184 | 472 | 2.6 | 107.7 | 1.69 / 239 / 91 / 16.0 | 0.13 / 3 / 1 / 0.3 | 1.28 / 472 / 184 / 31.6 |
