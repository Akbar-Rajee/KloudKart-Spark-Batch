### kk-rebuild `local-1797074547219` (tuning-6-tuned-range-write): 254 s wall clock

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 282 | 55 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 90 | 12 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 5 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 31 | 16 | 68 | 36 | 36 | 0 | 0 |
| events | 15 | 275 | 156 | 90 | 570 | 570 | 2,550 | 210 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 52 | 23 | 164 | 0 | 0 | 1308.0 / 27020.0 | 20.7 | 0.99 |
| 54 | events | overwrite at NativeMethodAccessorImpl.java:0 | 4 | 38 | 0 | 0 | 406 | 210 | 37250.0 / 38190.0 | 1.0 | 0.97 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 26 | 23 | 0 | 0 | 0 | 418.0 / 15362.0 | 36.8 | 0.99 |
| 52 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 22 | 23 | 406 | 0 | 0 | 337.0 / 13934.0 | 41.3 | 0.99 |
| 51 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 9 | 13 | 1 | 0 | 0 | 0 | 4268.0 / 8856.0 | 2.1 | 0.89 |
| 60 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 6 | 0 | 0 | 0 | 0 | 3254.0 / 4126.0 | 1.3 | 0.97 |
| 148 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 6 | 0 | 14 | 0 | 0 | 3691.0 / 4057.0 | 1.1 | 0.77 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 11 | 6 | 0 | 1 | 0 | 0 | 1588.0 / 2678.0 | 1.7 | 0.75 |
| 147 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 4 | 0 | 0 | 0 | 0 | 285.0 / 288.0 | 1.0 | 0.06 |
| 42 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 4 | 0 | 0 | 164 | 0 | 4052.0 / 4145.0 | 1.0 | 0.96 |
| 146 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 4 | 0 | 0 | 0 | 0 | 2.0 / 45.0 | 22.5 | 0.02 |
| 108 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 11 | 4 | 0 | 0 | 0 | 0 | 1290.0 / 2121.0 | 1.6 | 0.93 |
