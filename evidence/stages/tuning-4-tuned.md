### kk-rebuild `local-1797074029505` (tuning-4-tuned): wall clock not recorded (report taken before the history server had the whole app; the job time is in the run record and runtime report §3a)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 61 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 18 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 8 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 32 | 20 | 68 | 36 | 36 | 0 | 0 |
| events | 13 | 189 | 121 | 66 | 572 | 572 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 56 | 23 | 164 | 0 | 0 | 1229.0 / 32317.0 | 26.3 | 0.99 |
| 50 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 34 | 23 | 408 | 0 | 0 | 520.0 / 21373.0 | 41.1 | 0.99 |
| 52 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 26 | 0 | 0 | 408 | 0 | 22617.0 / 22999.0 | 1.0 | 0.90 |
| 58 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 9 | 0 | 0 | 0 | 0 | 4278.0 / 5337.0 | 1.2 | 0.98 |
| 146 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 7 | 0 | 14 | 0 | 0 | 4551.0 / 5007.0 | 1.1 | 0.83 |
| 142 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 6 | 0 | 1 | 0 | 0 | 905.0 / 2642.0 | 2.9 | 0.80 |
| 106 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 13 | 5 | 0 | 0 | 0 | 0 | 860.0 / 3752.0 | 4.4 | 0.97 |
| 145 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 389.0 / 399.0 | 1.0 | 0.07 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 5 | 0 | 0 | 0 | 0 | 2.0 / 82.0 | 41.0 | 0.02 |
| 148 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 5 | 0 | 0 | 1 | 0 | 551.0 / 551.0 | 1.0 | 0.03 |
| 188 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 4 | 0 | 0 | 0 | 0 | 2605.0 / 2617.0 | 1.0 | 0.59 |
| 190 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 0 | 0 | 138.0 / 138.0 | 1.0 | 0.01 |
