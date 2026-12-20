Machine: Spark container 4 CPU / 6 GB (4 GB heap), Spark 4.1.2 `local[4]`; host i7-10510U 4C/8T, 31 GB, Windows 11 + Docker Desktop (WSL2).

Sample: 31,575,936 curated events since 2026-04-01; product 10558 carries 12.8% of them. App `local-1797070537287`.

| variant | s | join/slowest stage | tasks | task p50 ms | task max ms | max/p50 | shuffle read p50 MB | shuffle read max MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| smj_no_aqe | 67.3 | 15 | 64 | 1169 | 22434 | 19.2 | 7.8 | 112.5 | 209.3 |
| smj_aqe_skew | 56.7 | 30 | 44 | 2387 | 5642 | 2.4 | 17.2 | 38.5 | 0.0 |
| broadcast | 30.0 | 40 | 19 | 6852 | 7816 | 1.1 | 0.0 | 0.0 | 0.0 |
| agg_product | 1.6 | 49 | 19 | 290 | 551 | 1.9 | 0.0 | 0.0 | 0.0 |
