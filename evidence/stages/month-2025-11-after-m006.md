### kk-reprocess_month `local-1797373773328` (month-2025-11-after-m006): 356 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 92 | 183 | 131 | 2 | 839 | 839 | 6,902 | 663 |
| reconcile_marts | 9 | 12 | 1 | 0 | 0 | 0 | 0 | 0 |
| marts | 56 | 293 | 41 | 1 | 18 | 18 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 52 | 10 | 1 | 3 | 3 | 0 | 0 |
| finance_corrections | 8 | 267 | 15 | 1 | 66 | 66 | 0 | 0 |
| order_lines | 13 | 67 | 63 | 1,364 | 47 | 47 | 0 | 0 |
| events | 15 | 44 | 60 | 0 | 271 | 271 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 28 | 31 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 259 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 54 | 0 | 402 | 0 | 332 | 49385.0 / 50276.0 | 1.0 | 0.96 |
| 69 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:202 | 10 | 44 | 0 | 0 | 0 | 0 | 14406.0 / 30484.0 | 2.1 | 0.98 |
| 265 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 38 | 0 | 402 | 0 | 332 | 33997.0 / 34850.0 | 1.0 | 0.95 |
| 62 | events | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 26 | 0 | 0 | 200 | 0 | 25685.0 / 25685.0 | 1.0 | 0.25 |
| 47 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 17 | 0 | 72 | 0 | 0 | 16050.0 / 16189.0 | 1.0 | 0.98 |
| 60 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 14 | 0 | 200 | 0 | 0 | 10944.0 / 13893.0 | 1.3 | 0.88 |
| 261 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 9 | 0 | 0 | 402 | 0 | 9192.0 / 9194.0 | 1.0 | 1.00 |
| 267 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 9 | 0 | 0 | 402 | 0 | 8545.0 / 8636.0 | 1.0 | 0.99 |
| 142 | marts | collect at /home/jovyan/work/src/kloudkart/marts.py:376 | 8 | 5 | 0 | 12 | 0 | 0 | 3148.0 / 3659.0 | 1.2 | 0.99 |
| 281 | publish | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 5 | 0 | 0 | 17 | 0 | 4837.0 / 4837.0 | 1.0 | 0.25 |
| 161 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 5 | 0 | 4 | 0 | 0 | 4345.0 / 4345.0 | 1.0 | 0.23 |
| 157 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 3 | 5 | 0 | 0 | 0 | 0 | 4591.0 / 4617.0 | 1.0 | 0.66 |
