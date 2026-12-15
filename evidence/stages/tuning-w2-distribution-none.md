### kk-rebuild `local-1797376955642` (tuning-w2-distribution-none): 396 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 29 | 1 | 1 | 0 | 0 | 0 | 0 |
| marts | 47 | 420 | 67 | 5 | 54 | 54 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 390 | 32 | 33 | 18 | 18 | 0 | 0 |
| finance_corrections | 25 | 505 | 13 | 2 | 43 | 43 | 0 | 0 |
| order_lines | 11 | 58 | 33 | 341 | 92 | 92 | 0 | 0 |
| events | 18 | 208 | 234 | 150 | 420 | 420 | 4,322 | 410 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 53 | events | overwrite at NativeMethodAccessorImpl.java:0 | 80 | 127 | 23 | 0 | 0 | 0 | 1158.0 / 68347.0 | 59.0 | 0.98 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 80 | 72 | 23 | 420 | 0 | 0 | 928.0 / 32648.0 | 35.2 | 0.99 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 31 | 0 | 0 | 420 | 410 | 30221.0 / 31058.0 | 1.0 | 0.94 |
| 139 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:212 | 101 | 15 | 3 | 0 | 0 | 0 | 135.0 / 4313.0 | 31.9 | 0.97 |
| 70 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 2 | 13 | 0 | 0 | 45 | 0 | 12603.0 / 12603.0 | 1.0 | 0.45 |
| 64 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:202 | 9 | 10 | 0 | 0 | 0 | 0 | 4187.0 / 6626.0 | 1.6 | 0.94 |
| 178 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 12 | 10 | 1 | 37 | 0 | 0 | 3042.0 / 3591.0 | 1.2 | 0.94 |
| 172 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 101 | 9 | 3 | 5 | 0 | 0 | 94.0 / 2054.0 | 21.9 | 0.94 |
| 175 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 9 | 0 | 0 | 0 | 0 | 137.0 / 163.0 | 1.2 | 0.01 |
| 174 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 9 | 0 | 0 | 0 | 0 | 1.0 / 38.0 | 38.0 | 0.00 |
| 180 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 7 | 0 | 4 | 37 | 0 | 6497.0 / 6497.0 | 1.0 | 0.47 |
| 131 | reconcile_and_quality_gate | collect at /home/jovyan/work/src/kloudkart/quality.py:126 | 101 | 6 | 3 | 0 | 0 | 0 | 93.0 / 1296.0 | 13.9 | 0.95 |
