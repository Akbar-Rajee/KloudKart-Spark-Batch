### kk-reprocess_month `local-1797348518580` (month-2025-11-fast-169s): 275 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 92 | 183 | 90 | 2 | 839 | 839 | 6,666 | 664 |
| marts | 56 | 281 | 38 | 1 | 18 | 18 | 0 | 0 |
| reconcile_and_quality_gate | 26 | 56 | 6 | 1 | 3 | 3 | 0 | 0 |
| finance_corrections | 8 | 267 | 13 | 1 | 66 | 66 | 0 | 0 |
| order_lines | 13 | 67 | 47 | 1,364 | 47 | 47 | 0 | 0 |
| events | 15 | 44 | 53 | 0 | 271 | 271 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 28 | 31 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 249 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 37 | 0 | 402 | 0 | 332 | 33058.0 / 33955.0 | 1.0 | 0.95 |
| 69 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 10 | 32 | 0 | 0 | 0 | 0 | 11531.0 / 21769.0 | 1.9 | 0.98 |
| 255 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 31 | 0 | 402 | 0 | 332 | 27335.0 / 28293.0 | 1.0 | 0.95 |
| 62 | events | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 23 | 0 | 0 | 200 | 0 | 22621.0 / 22621.0 | 1.0 | 0.25 |
| 47 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 15 | 0 | 72 | 0 | 0 | 14709.0 / 14961.0 | 1.0 | 0.98 |
| 60 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 12 | 0 | 200 | 0 | 0 | 9176.0 / 11917.0 | 1.3 | 0.87 |
| 251 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 7 | 0 | 0 | 402 | 0 | 7473.0 / 7479.0 | 1.0 | 1.00 |
| 257 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 7 | 0 | 0 | 402 | 0 | 6700.0 / 6703.0 | 1.0 | 0.99 |
| 145 | marts | collect at /home/jovyan/work/src/kloudkart/marts.py:362 | 8 | 4 | 0 | 12 | 0 | 0 | 2616.0 / 2870.0 | 1.1 | 0.98 |
| 212 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 4 | 0 | 0 | 0 | 0 | 1403.0 / 1597.0 | 1.1 | 0.33 |
| 85 | finance_corrections | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 8 | 4 | 0 | 66 | 0 | 0 | 1815.0 / 1928.0 | 1.1 | 0.93 |
| 86 | finance_corrections | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 0 | 0 | 753.0 / 753.0 | 1.0 | 0.05 |
