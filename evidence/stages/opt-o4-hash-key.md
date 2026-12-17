### kk-rebuild `local-1797412215415` (opt-o4-hash-key): 396 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 22 | 28 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 70 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 136 | 28 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 16 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 36 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 214 | 232 | 139 | 1,549 | 1,549 | 4,060 | 793 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 69 | 23 | 483 | 0 | 0 | 914.0 / 31972.0 | 35.0 | 0.99 |
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 68 | 23 | 1,061 | 0 | 0 | 764.0 / 34550.0 | 45.2 | 1.00 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 66 | 0 | 0 | 1,061 | 0 | 54649.0 / 57317.0 | 1.0 | 0.89 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 25 | 0 | 0 | 483 | 793 | 23792.0 / 25004.0 | 1.1 | 0.95 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 18 | 0 | 29 | 0 | 0 | 6512.0 / 7805.0 | 1.2 | 0.49 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:233 | 25 | 13 | 0 | 0 | 0 | 0 | 2007.0 / 3024.0 | 1.5 | 0.96 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:233 | 9 | 12 | 0 | 0 | 0 | 0 | 4750.0 / 7517.0 | 1.6 | 0.96 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 8 | 0 | 1 | 0 | 0 | 1077.0 / 2087.0 | 1.9 | 0.93 |
| 186 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 8 | 0 | 0 | 0 | 0 | 82.0 / 100.0 | 1.2 | 0.01 |
| 189 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 7 | 0 | 0 | 1 | 0 | 498.0 / 498.0 | 1.0 | 0.02 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 7 | 0 | 46 | 45 | 0 | 6725.0 / 6725.0 | 1.0 | 0.45 |
| 77 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 2 | 6 | 0 | 0 | 46 | 0 | 6137.0 / 6137.0 | 1.0 | 0.42 |
