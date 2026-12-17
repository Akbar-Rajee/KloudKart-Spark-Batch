### kk-rebuild `local-1797412620018` (opt-o5-baseline-again): 426 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 22 | 28 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 70 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 136 | 32 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 15 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 40 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 214 | 251 | 150 | 1,486 | 1,486 | 4,396 | 410 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 76 | 23 | 420 | 0 | 0 | 957.0 / 36663.0 | 38.3 | 0.99 |
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 73 | 23 | 1,061 | 0 | 0 | 771.0 / 36074.0 | 46.8 | 0.99 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 68 | 0 | 0 | 1,061 | 0 | 57383.0 / 59252.0 | 1.0 | 0.90 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 29 | 0 | 0 | 420 | 410 | 28302.0 / 29247.0 | 1.0 | 0.95 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:233 | 25 | 15 | 0 | 0 | 0 | 0 | 2150.0 / 3593.0 | 1.7 | 0.96 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:233 | 9 | 12 | 0 | 0 | 0 | 0 | 4916.0 / 8256.0 | 1.7 | 0.95 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 10 | 0 | 29 | 0 | 0 | 5598.0 / 6824.0 | 1.2 | 0.82 |
| 183 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 8 | 0 | 1 | 0 | 0 | 1212.0 / 1932.0 | 1.6 | 0.93 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 8 | 0 | 46 | 45 | 0 | 7671.0 / 7671.0 | 1.0 | 0.44 |
| 186 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 8 | 0 | 0 | 0 | 0 | 195.0 / 207.0 | 1.1 | 0.02 |
| 77 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 2 | 8 | 0 | 0 | 46 | 0 | 7465.0 / 7465.0 | 1.0 | 0.41 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 7 | 0 | 0 | 0 | 0 | 1.0 / 36.0 | 36.0 | 0.00 |
