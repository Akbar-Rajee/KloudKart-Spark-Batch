### kk-rebuild `local-1797375310318` (tuning-w0-warmup): 445 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 69 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 137 | 29 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 15 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 37 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 214 | 264 | 150 | 1,486 | 1,486 | 4,322 | 410 |
| reference | 4 | 4 | 2 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 16 | 34 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 28 | 31 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 64 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 77 | 23 | 420 | 0 | 0 | 1014.0 / 32710.0 | 32.3 | 0.99 |
| 79 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 75 | 0 | 0 | 1,061 | 0 | 60880.0 / 63500.0 | 1.0 | 0.87 |
| 77 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 74 | 23 | 1,061 | 0 | 0 | 696.0 / 40642.0 | 58.4 | 0.99 |
| 66 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 31 | 0 | 0 | 420 | 410 | 28993.0 / 30806.0 | 1.1 | 0.94 |
| 176 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:212 | 25 | 15 | 0 | 0 | 0 | 0 | 2115.0 / 3532.0 | 1.7 | 0.96 |
| 92 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:202 | 9 | 12 | 0 | 0 | 0 | 0 | 4750.0 / 8575.0 | 1.8 | 0.96 |
| 213 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 9 | 0 | 29 | 0 | 0 | 4648.0 / 6114.0 | 1.3 | 0.80 |
| 209 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 8 | 0 | 1 | 0 | 0 | 1241.0 / 1847.0 | 1.5 | 0.94 |
| 212 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 8 | 0 | 0 | 0 | 0 | 173.0 / 178.0 | 1.0 | 0.02 |
| 211 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 8 | 0 | 0 | 0 | 0 | 1.0 / 34.0 | 34.0 | 0.00 |
| 98 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 7 | 0 | 46 | 45 | 0 | 6899.0 / 6899.0 | 1.0 | 0.45 |
| 101 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 2 | 6 | 0 | 0 | 46 | 0 | 6326.0 / 6326.0 | 1.0 | 0.40 |
