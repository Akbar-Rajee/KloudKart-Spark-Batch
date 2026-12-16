### kk-rebuild `local-1797074818803` (tuning-7-tuned-again): wall clock not recorded (report taken before the history server had the whole app; the job time is in the run record and runtime report §3a)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 62 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 14 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 5 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 32 | 21 | 68 | 36 | 36 | 0 | 0 |
| events | 13 | 189 | 112 | 66 | 572 | 572 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 51 | 23 | 164 | 0 | 0 | 1179.0 / 28099.0 | 23.8 | 0.99 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 31 | 23 | 408 | 0 | 0 | 388.0 / 19785.0 | 51.0 | 0.99 |
| 52 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 25 | 0 | 0 | 408 | 0 | 20695.0 / 21561.0 | 1.0 | 0.89 |
| 58 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 10 | 0 | 0 | 0 | 0 | 5033.0 / 6475.0 | 1.3 | 0.97 |
| 146 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 6 | 0 | 14 | 0 | 0 | 4462.0 / 4540.0 | 1.0 | 0.83 |
| 142 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 6 | 0 | 1 | 0 | 0 | 1180.0 / 3055.0 | 2.6 | 0.87 |
| 145 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 193.0 / 200.0 | 1.0 | 0.04 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 5 | 0 | 0 | 0 | 0 | 1.0 / 1.0 | 1.0 | 0.00 |
| 188 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 2522.0 / 2556.0 | 1.0 | 0.49 |
| 106 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 13 | 5 | 0 | 0 | 0 | 0 | 1476.0 / 2439.0 | 1.7 | 0.97 |
| 148 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 1 | 0 | 376.0 / 376.0 | 1.0 | 0.02 |
| 190 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 0 | 0 | 14.0 / 14.0 | 1.0 | 0.00 |
