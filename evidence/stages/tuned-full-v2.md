### kk-rebuild `local-1797064932874` (tuned-full-v2): 1,118 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 49 | 339 | 154 | 2 | 120 | 120 | 773 | 12 |
| reconcile_and_quality_gate | 23 | 303 | 52 | 10 | 59 | 59 | 0 | 0 |
| finance_corrections | 26 | 496 | 43 | 2 | 179 | 179 | 0 | 0 |
| order_lines | 10 | 48 | 100 | 681 | 379 | 379 | 2,147 | 139 |
| events | 13 | 267 | 832 | 238 | 6,148 | 6,148 | 28,093 | 2,699 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 1 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 2 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 262 | 24 | 1,624 | 0 | 1,073 | 1461.0 / 72115.0 | 49.4 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 257 | 24 | 4,525 | 0 | 0 | 1646.0 / 64852.0 | 39.4 |
| 52 | events | overwrite at NativeMethodAccessorImpl.java:0 | 25 | 217 | 0 | 0 | 4,525 | 0 | 36635.0 / 56138.0 | 1.5 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 13 | 93 | 0 | 0 | 1,624 | 1,626 | 29467.0 / 31203.0 | 1.1 |
| 174 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 8 | 44 | 0 | 91 | 0 | 0 | 11534.0 / 12678.0 | 1.1 |
| 58 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 10 | 43 | 0 | 0 | 0 | 0 | 19713.0 / 23582.0 | 1.2 |
| 172 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 58 | 22 | 1 | 3 | 0 | 0 | 1369.0 / 2744.0 | 2.0 |
| 176 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 22 | 0 | 0 | 3 | 0 | 313.0 / 313.0 | 1.0 |
| 61 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 21 | 0 | 193 | 186 | 91 | 20058.0 / 20872.0 | 1.0 |
| 173 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 21 | 0 | 0 | 0 | 0 | 80.0 / 105.0 | 1.3 |
| 64 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 4 | 20 | 0 | 0 | 193 | 48 | 15027.0 / 20084.0 | 1.3 |
| 134 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:188 | 58 | 19 | 1 | 0 | 0 | 0 | 1032.0 / 2353.0 | 2.3 |
