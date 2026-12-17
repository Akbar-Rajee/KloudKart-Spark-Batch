### kk-rebuild `local-1797411263116` (opt-o2-read-split-32m): 515 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 22 | 28 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 23 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 48 | 326 | 76 | 2 | 40 | 40 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 136 | 25 | 4 | 14 | 14 | 0 | 0 |
| finance_corrections | 26 | 488 | 12 | 2 | 46 | 46 | 0 | 0 |
| order_lines | 13 | 61 | 42 | 341 | 140 | 140 | 0 | 0 |
| events | 20 | 664 | 333 | 150 | 1,488 | 1,488 | 4,396 | 409 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 305 | 110 | 23 | 1,062 | 0 | 0 | 493.0 / 20654.0 | 41.9 | 0.99 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 102 | 0 | 0 | 1,062 | 0 | 90021.0 / 94430.0 | 1.0 | 0.92 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 305 | 85 | 23 | 421 | 0 | 0 | 347.0 / 20135.0 | 58.0 | 0.98 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 31 | 0 | 0 | 421 | 409 | 30344.0 / 30801.0 | 1.0 | 0.97 |
| 68 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:233 | 9 | 13 | 0 | 0 | 0 | 0 | 5180.0 / 8351.0 | 1.6 | 0.96 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:233 | 25 | 12 | 0 | 0 | 0 | 0 | 1758.0 / 3019.0 | 1.7 | 0.95 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 10 | 0 | 46 | 45 | 0 | 10379.0 / 10379.0 | 1.0 | 0.46 |
| 187 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 10 | 0 | 29 | 0 | 0 | 5828.0 / 7242.0 | 1.2 | 0.82 |
| 183 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 25 | 8 | 0 | 1 | 0 | 0 | 1166.0 / 1998.0 | 1.7 | 0.93 |
| 186 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 8 | 0 | 0 | 0 | 0 | 163.0 / 168.0 | 1.0 | 0.02 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 8 | 0 | 0 | 0 | 0 | 1.0 / 42.0 | 42.0 | 0.00 |
| 189 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 7 | 0 | 0 | 1 | 0 | 674.0 / 674.0 | 1.0 | 0.03 |
