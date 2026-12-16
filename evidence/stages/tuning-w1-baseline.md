### kk-rebuild `local-1797376180741` (tuning-w1-baseline): 396 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 65 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 137 | 27 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 15 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 37 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 214 | 242 | 150 | 1,486 | 1,486 | 4,322 | 410 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 71 | 23 | 1,061 | 0 | 0 | 789.0 / 36949.0 | 46.8 | 1.00 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 69 | 23 | 420 | 0 | 0 | 916.0 / 32283.0 | 35.2 | 0.99 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 68 | 0 | 0 | 1,061 | 0 | 57482.0 / 59504.0 | 1.0 | 0.89 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 29 | 0 | 0 | 420 | 410 | 27772.0 / 29282.0 | 1.1 | 0.94 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:212 | 25 | 14 | 0 | 0 | 0 | 0 | 1957.0 / 3355.0 | 1.7 | 0.96 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:202 | 9 | 12 | 0 | 0 | 0 | 0 | 5186.0 / 7956.0 | 1.5 | 0.96 |
| 189 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 9 | 0 | 29 | 0 | 0 | 5131.0 / 6412.0 | 1.2 | 0.82 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 8 | 0 | 46 | 45 | 0 | 8179.0 / 8179.0 | 1.0 | 0.45 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 8 | 0 | 1 | 0 | 0 | 1077.0 / 2050.0 | 1.9 | 0.95 |
| 188 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 8 | 0 | 0 | 0 | 0 | 159.0 / 169.0 | 1.1 | 0.02 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 7 | 0 | 0 | 0 | 0 | 1.0 / 13.0 | 13.0 | 0.00 |
| 77 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 2 | 6 | 0 | 0 | 46 | 0 | 6336.0 / 6336.0 | 1.0 | 0.42 |
