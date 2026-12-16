### kk-rebuild `local-1797377718117` (tuning-w3-zstd-level-1): 408 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 66 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 137 | 27 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 14 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 36 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 214 | 255 | 150 | 1,486 | 1,486 | 4,322 | 410 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 75 | 23 | 1,061 | 0 | 0 | 781.0 / 41034.0 | 52.5 | 1.00 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 74 | 23 | 420 | 0 | 0 | 917.0 / 36271.0 | 39.6 | 0.99 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 70 | 0 | 0 | 1,061 | 0 | 59325.0 / 61517.0 | 1.0 | 0.90 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 31 | 0 | 0 | 420 | 410 | 29406.0 / 31155.0 | 1.1 | 0.95 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:212 | 25 | 14 | 0 | 0 | 0 | 0 | 2018.0 / 3676.0 | 1.8 | 0.96 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:202 | 9 | 12 | 0 | 0 | 0 | 0 | 4415.0 / 8225.0 | 1.9 | 0.95 |
| 189 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 10 | 0 | 29 | 0 | 0 | 4945.0 / 6617.0 | 1.3 | 0.81 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 8 | 0 | 1 | 0 | 0 | 992.0 / 1859.0 | 1.9 | 0.93 |
| 188 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 7 | 0 | 0 | 0 | 0 | 116.0 / 162.0 | 1.4 | 0.02 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 7 | 0 | 46 | 45 | 0 | 7227.0 / 7227.0 | 1.0 | 0.45 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 7 | 0 | 0 | 0 | 0 | 1.0 / 22.0 | 22.0 | 0.00 |
| 77 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 2 | 6 | 0 | 0 | 46 | 0 | 5923.0 / 5923.0 | 1.0 | 0.41 |
