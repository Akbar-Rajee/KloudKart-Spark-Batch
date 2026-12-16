### kk-rebuild `local-1797378505194` (tuning-w4-baseline-again): 434 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 78 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 137 | 32 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 14 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 43 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 214 | 261 | 150 | 1,486 | 1,486 | 4,322 | 410 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 2 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 73 | 23 | 1,061 | 0 | 0 | 782.0 / 38706.0 | 49.5 | 1.00 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 73 | 23 | 420 | 0 | 0 | 1009.0 / 33149.0 | 32.9 | 0.99 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 73 | 0 | 0 | 1,061 | 0 | 61923.0 / 63436.0 | 1.0 | 0.89 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 37 | 0 | 0 | 420 | 410 | 35790.0 / 37341.0 | 1.0 | 0.96 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:202 | 9 | 16 | 0 | 0 | 0 | 0 | 6965.0 / 10673.0 | 1.5 | 0.96 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:212 | 25 | 16 | 0 | 0 | 0 | 0 | 2051.0 / 5042.0 | 2.5 | 0.96 |
| 189 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 11 | 0 | 29 | 0 | 0 | 6026.0 / 8267.0 | 1.4 | 0.84 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 10 | 0 | 1 | 0 | 0 | 1367.0 / 2428.0 | 1.8 | 0.94 |
| 188 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 9 | 0 | 0 | 0 | 0 | 125.0 / 125.0 | 1.0 | 0.01 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 9 | 0 | 0 | 0 | 0 | 1.0 / 41.0 | 41.0 | 0.00 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 8 | 0 | 46 | 45 | 0 | 8081.0 / 8081.0 | 1.0 | 0.45 |
| 191 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 7 | 0 | 0 | 1 | 0 | 625.0 / 625.0 | 1.0 | 0.02 |
