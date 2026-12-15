### kk-rebuild `local-1797352306663` (full-2026-12-15-memory): 1,491 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 49 | 339 | 216 | 2 | 119 | 119 | 0 | 0 |
| reconcile_and_quality_gate | 25 | 306 | 75 | 10 | 59 | 59 | 0 | 0 |
| finance_corrections | 26 | 494 | 39 | 2 | 179 | 179 | 0 | 0 |
| order_lines | 13 | 77 | 133 | 1,364 | 576 | 576 | 3,322 | 210 |
| events | 20 | 306 | 1,090 | 459 | 6,169 | 6,169 | 30,543 | 2,766 |
| reference | 4 | 4 | 2 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 6 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 370 | 24 | 1,644 | 0 | 1,151 | 2071.0 / 134256.0 | 64.8 | 1.00 |
| 53 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 303 | 24 | 4,505 | 0 | 0 | 2508.0 / 91794.0 | 36.6 | 1.00 |
| 55 | events | overwrite at NativeMethodAccessorImpl.java:0 | 24 | 296 | 0 | 0 | 4,505 | 0 | 54780.0 / 84948.0 | 1.6 | 0.98 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 13 | 104 | 0 | 0 | 1,644 | 1,616 | 34202.0 / 35893.0 | 1.0 | 0.96 |
| 68 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 10 | 42 | 0 | 0 | 0 | 0 | 17722.0 / 25457.0 | 1.4 | 0.99 |
| 192 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 8 | 34 | 0 | 90 | 0 | 0 | 17079.0 / 19743.0 | 1.2 | 0.98 |
| 194 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 34 | 0 | 0 | 3 | 0 | 678.0 / 678.0 | 1.0 | 0.01 |
| 188 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 58 | 32 | 1 | 3 | 0 | 0 | 1951.0 / 4747.0 | 2.4 | 0.98 |
| 191 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 32 | 0 | 0 | 0 | 0 | 131.0 / 188.0 | 1.4 | 0.00 |
| 190 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 31 | 0 | 0 | 0 | 0 | 1.0 / 13.0 | 13.0 | 0.00 |
| 152 | reconcile_and_quality_gate | first at /home/jovyan/work/src/kloudkart/quality.py:207 | 58 | 29 | 1 | 0 | 0 | 0 | 1682.0 / 4027.0 | 2.4 | 0.99 |
| 71 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 26 | 0 | 192 | 185 | 87 | 25940.0 / 26468.0 | 1.0 | 0.98 |
