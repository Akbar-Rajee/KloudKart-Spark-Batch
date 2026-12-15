### kk-rebuild `local-1797060675271` (tuned-full-under-swap): 1,782 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 10 | 13 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 40 | 334 | 176 | 2 | 119 | 119 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 311 | 64 | 10 | 56 | 56 | 0 | 0 |
| finance_corrections | 26 | 497 | 41 | 2 | 179 | 179 | 0 | 0 |
| order_lines | 11 | 49 | 115 | 680 | 379 | 565 | 3,154 | 181 |
| events | 18 | 450 | 1,434 | 189 | 6,107 | 6,107 | 59,776 | 5,994 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 19 | 22 | 5 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|
| 54 | events | overwrite at NativeMethodAccessorImpl.java:0 | 21 | 460 | 0 | 0 | 4,508 | 3,297 | 86738.0 / 107229.0 | 1.2 |
| 41 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 273 | 24 | 1,600 | 0 | 1,106 | 1521.0 / 77663.0 | 51.1 |
| 52 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 213 | 24 | 4,508 | 0 | 0 | 1669.0 / 52100.0 | 31.2 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 89 | 163 | 24 | 0 | 0 | 0 | 1319.0 / 42935.0 | 32.6 |
| 51 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 16 | 126 | 1 | 0 | 0 | 0 | 31021.0 / 36519.0 | 1.2 |
| 36 | events | collect at /home/jovyan/work/kloudkart/pipeline.py:114 | 89 | 124 | 24 | 0 | 0 | 0 | 1439.0 / 30974.0 | 21.5 |
| 43 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 13 | 72 | 0 | 0 | 1,600 | 1,592 | 22210.0 / 23691.0 | 1.1 |
| 178 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 9 | 54 | 0 | 91 | 0 | 0 | 13415.0 / 15304.0 | 1.1 |
| 60 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 10 | 46 | 0 | 0 | 0 | 0 | 21025.0 / 24602.0 | 1.2 |
| 138 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:188 | 59 | 25 | 1 | 0 | 0 | 0 | 1153.0 / 5828.0 | 5.1 |
| 176 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 59 | 25 | 1 | 2 | 0 | 0 | 1473.0 / 3480.0 | 2.4 |
| 180 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 23 | 0 | 0 | 2 | 0 | 556.0 / 556.0 | 1.0 |
