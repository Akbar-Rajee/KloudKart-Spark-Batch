### kk-reprocess_month `local-1797382093176` (month-2025-11-slow-197s): 208 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 12 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 52 | 303 | 38 | 1 | 17 | 17 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 52 | 11 | 1 | 3 | 3 | 0 | 0 |
| finance_corrections | 8 | 268 | 16 | 1 | 66 | 66 | 0 | 0 |
| order_lines | 13 | 67 | 58 | 1,361 | 47 | 47 | 0 | 0 |
| events | 15 | 44 | 58 | 0 | 271 | 271 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 62 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:202 | 10 | 40 | 0 | 0 | 0 | 0 | 13135.0 / 28188.0 | 2.1 | 0.98 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 22 | 0 | 0 | 200 | 0 | 22221.0 / 22221.0 | 1.0 | 0.25 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 19 | 0 | 72 | 0 | 0 | 18083.0 / 18424.0 | 1.0 | 0.99 |
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 14 | 0 | 200 | 0 | 0 | 10424.0 / 13702.0 | 1.3 | 0.87 |
| 135 | marts | collect at /home/jovyan/work/src/kloudkart/marts.py:376 | 9 | 6 | 0 | 12 | 0 | 0 | 1953.0 / 3465.0 | 1.8 | 0.95 |
| 78 | finance_corrections | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 9 | 5 | 0 | 66 | 0 | 0 | 2339.0 / 2572.0 | 1.1 | 0.91 |
| 79 | finance_corrections | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 5 | 0 | 0 | 0 | 0 | 907.0 / 907.0 | 1.0 | 0.05 |
| 148 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 4 | 0 | 0 | 4231.0 / 4231.0 | 1.0 | 0.24 |
| 74 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 11 | 4 | 340 | 8 | 16 | 0 | 5.0 / 3700.0 | 740.0 | 0.25 |
| 111 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:227 | 3 | 4 | 0 | 0 | 0 | 0 | 3545.0 / 3616.0 | 1.0 | 0.64 |
| 68 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 7 | 16 | 0 | 3509.0 / 3509.0 | 1.0 | 0.25 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 3 | 4 | 0 | 0 | 0 | 0 | 3397.0 / 3466.0 | 1.0 | 0.65 |
