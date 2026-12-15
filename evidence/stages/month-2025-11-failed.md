### kk-reprocess_month `local-1797066098819` (month-2025-11-failed): 193 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| marts | 16 | 227 | 21 | 1 | 16 | 16 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 303 | 55 | 10 | 3 | 3 | 0 | 0 |
| finance_corrections | 8 | 267 | 16 | 1 | 66 | 66 | 0 | 0 |
| order_lines | 10 | 42 | 40 | 681 | 23 | 23 | 0 | 0 |
| events | 13 | 39 | 50 | 0 | 271 | 271 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 1 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 2 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|
| 58 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 10 | 32 | 0 | 0 | 0 | 0 | 13828.0 / 19281.0 | 1.4 |
| 52 | events | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 20 | 0 | 0 | 200 | 0 | 19933.0 / 19933.0 | 1.0 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 15 | 0 | 71 | 0 | 0 | 15008.0 / 15037.0 | 1.0 |
| 99 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:188 | 58 | 14 | 1 | 0 | 0 | 0 | 848.0 / 2165.0 | 2.6 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 13 | 0 | 200 | 0 | 0 | 8794.0 / 12560.0 | 1.4 |
| 91 | reconcile_and_quality_gate | collect at /home/jovyan/work/kloudkart/dq.py:74 | 58 | 11 | 1 | 0 | 0 | 0 | 605.0 / 3035.0 | 5.0 |
| 122 | reconcile_and_quality_gate | collect at /home/jovyan/work/kloudkart/dq.py:257 | 58 | 8 | 1 | 0 | 0 | 0 | 551.0 / 842.0 | 1.5 |
| 106 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:233 | 8 | 8 | 0 | 1 | 0 | 0 | 582.0 / 1044.0 | 1.8 |
| 107 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:233 | 58 | 8 | 6 | 1 | 0 | 0 | 370.0 / 1418.0 | 3.8 |
| 126 | marts | collect at /home/jovyan/work/kloudkart/marts.py:283 | 8 | 5 | 0 | 12 | 0 | 0 | 3768.0 / 3927.0 | 1.0 |
| 70 | finance_corrections | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 5 | 0 | 0 | 0 | 0 | 308.0 / 308.0 | 1.0 |
| 69 | finance_corrections | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 8 | 5 | 0 | 66 | 0 | 0 | 2395.0 / 3492.0 | 1.5 |
