### kk-rebuild `local-1797433897775` (full-2026-12-16-final): 1,160 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 22 | 28 | 0 | 0 | 0 | 0 | 0 | 0 |
| reconcile_marts | 9 | 25 | 2 | 1 | 0 | 0 | 0 | 0 |
| marts | 49 | 369 | 183 | 3 | 119 | 119 | 0 | 0 |
| reconcile_and_quality_gate | 22 | 246 | 98 | 9 | 59 | 59 | 0 | 0 |
| finance_corrections | 26 | 494 | 33 | 2 | 179 | 179 | 0 | 0 |
| order_lines | 13 | 81 | 117 | 1,364 | 580 | 580 | 1,074 | 1 |
| events | 26 | 465 | 780 | 490 | 5,078 | 5,078 | 12,936 | 167 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 64 | events | overwrite at NativeMethodAccessorImpl.java:0 | 24 | 248 | 0 | 0 | 4,505 | 0 | 44760.0 / 62559.0 | 1.4 | 0.97 |
| 62 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 238 | 24 | 4,505 | 0 | 0 | 1882.0 / 61296.0 | 32.6 | 1.00 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 237 | 24 | 534 | 0 | 167 | 1594.0 / 69839.0 | 43.8 | 1.00 |
| 161 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:233 | 58 | 50 | 1 | 0 | 0 | 0 | 3183.0 / 6551.0 | 2.1 | 0.99 |
| 77 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:233 | 10 | 38 | 0 | 0 | 0 | 0 | 15092.0 / 24250.0 | 1.6 | 0.98 |
| 196 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 8 | 32 | 0 | 90 | 0 | 0 | 15962.0 / 17451.0 | 1.1 | 0.98 |
| 198 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 31 | 0 | 0 | 3 | 0 | 942.0 / 942.0 | 1.0 | 0.01 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 32 | 29 | 0 | 0 | 534 | 0 | 3402.0 / 5041.0 | 1.5 | 0.98 |
| 192 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 58 | 27 | 1 | 3 | 0 | 0 | 1888.0 / 2602.0 | 1.4 | 0.98 |
| 195 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 27 | 0 | 0 | 0 | 0 | 152.0 / 162.0 | 1.1 | 0.00 |
| 194 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 26 | 0 | 0 | 0 | 0 | 1.0 / 8.0 | 8.0 | 0.00 |
| 83 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 24 | 0 | 196 | 185 | 0 | 17299.0 / 17482.0 | 1.0 | 0.86 |
