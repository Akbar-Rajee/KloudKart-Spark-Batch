### kk-rebuild `local-1797410691608` (opt-o1-baseline): 559 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 22 | 28 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 74 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 136 | 32 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 19 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 41 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 214 | 368 | 150 | 1,486 | 1,486 | 4,396 | 410 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 5 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 111 | 23 | 420 | 0 | 0 | 1395.0 / 56291.0 | 40.4 | 0.99 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 100 | 0 | 0 | 1,061 | 0 | 85429.0 / 88306.0 | 1.0 | 0.90 |
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 99 | 23 | 1,061 | 0 | 0 | 1215.0 / 48855.0 | 40.2 | 1.00 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 50 | 0 | 0 | 420 | 410 | 49891.0 / 50449.0 | 1.0 | 0.95 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:233 | 25 | 15 | 0 | 0 | 0 | 0 | 2215.0 / 3482.0 | 1.6 | 0.95 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:233 | 9 | 13 | 0 | 0 | 0 | 0 | 5275.0 / 8297.0 | 1.6 | 0.95 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 11 | 0 | 29 | 0 | 0 | 6352.0 / 8399.0 | 1.3 | 0.86 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 9 | 0 | 46 | 45 | 0 | 9336.0 / 9336.0 | 1.0 | 0.45 |
| 183 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 9 | 0 | 1 | 0 | 0 | 1328.0 / 2259.0 | 1.7 | 0.93 |
| 186 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 8 | 0 | 0 | 0 | 0 | 227.0 / 237.0 | 1.0 | 0.02 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 8 | 0 | 0 | 0 | 0 | 1.0 / 20.0 | 20.0 | 0.00 |
| 189 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 8 | 0 | 0 | 1 | 0 | 629.0 / 629.0 | 1.0 | 0.02 |
