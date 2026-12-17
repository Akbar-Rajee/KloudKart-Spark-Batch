### kk-rebuild `local-1797411788236` (opt-o3-advisory-32m): 419 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 22 | 28 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 86 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 136 | 34 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 16 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 38 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 286 | 234 | 149 | 1,486 | 1,486 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 76 | 23 | 420 | 0 | 0 | 1066.0 / 35197.0 | 33.0 | 0.99 |
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 72 | 23 | 1,061 | 0 | 0 | 829.0 / 36298.0 | 43.8 | 1.00 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 71 | 0 | 0 | 1,061 | 0 | 58518.0 / 61278.0 | 1.0 | 0.88 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:233 | 25 | 16 | 0 | 0 | 0 | 0 | 2448.0 / 4220.0 | 1.7 | 0.96 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 14 | 0 | 29 | 0 | 0 | 8075.0 / 10175.0 | 1.3 | 0.83 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:233 | 9 | 13 | 0 | 0 | 0 | 0 | 5646.0 / 8837.0 | 1.6 | 0.94 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 16 | 11 | 0 | 0 | 420 | 0 | 2941.0 / 3637.0 | 1.2 | 0.98 |
| 183 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 11 | 0 | 1 | 0 | 0 | 1471.0 / 2721.0 | 1.8 | 0.95 |
| 186 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 11 | 0 | 0 | 0 | 0 | 154.0 / 166.0 | 1.1 | 0.01 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 11 | 0 | 0 | 0 | 0 | 1.0 / 13.0 | 13.0 | 0.00 |
| 189 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 9 | 0 | 0 | 1 | 0 | 794.0 / 794.0 | 1.0 | 0.02 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 8 | 0 | 46 | 45 | 0 | 7576.0 / 7576.0 | 1.0 | 0.45 |
