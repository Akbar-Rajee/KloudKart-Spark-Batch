### kk-rebuild `local-1797072960058` (tuning-1-default): wall clock not recorded (report taken before the history server had the whole app; the job time is in the run record and runtime report §3a)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 49 | 704 | 56 | 1 | 70 | 70 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 128 | 15 | 4 | 8 | 8 | 0 | 0 |
| finance_corrections | 26 | 1444 | 21 | 2 | 32 | 32 | 0 | 0 |
| order_lines | 10 | 36 | 23 | 68 | 75 | 75 | 0 | 0 |
| events | 14 | 9811 | 194 | 66 | 1,216 | 1,216 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 4 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 41 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 293 | 63 | 23 | 243 | 0 | 0 | 425.0 / 15881.0 | 37.4 | 0.97 |
| 38 | events | parquet at NativeMethodAccessorImpl.java:0 | 9188 | 57 | 0 | 0 | 0 | 0 | 0.0 / 68.0 | - | 0.02 |
| 51 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 293 | 38 | 23 | 973 | 0 | 0 | 128.0 / 11203.0 | 87.5 | 0.99 |
| 53 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 28 | 0 | 0 | 973 | 0 | 24592.0 / 25665.0 | 1.0 | 0.92 |
| 175 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 12 | 0 | 32 | 0 | 0 | 5425.0 / 5648.0 | 1.0 | 0.55 |
| 59 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 7 | 9 | 0 | 0 | 0 | 0 | 4870.0 / 8517.0 | 1.7 | 0.97 |
| 62 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 8 | 0 | 38 | 37 | 0 | 7806.0 / 7811.0 | 1.0 | 0.98 |
| 43 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 5 | 7 | 0 | 0 | 243 | 0 | 6388.0 / 6399.0 | 1.0 | 0.99 |
| 177 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 2 | 6 | 0 | 0 | 3 | 0 | 593.0 / 593.0 | 1.0 | 0.04 |
| 174 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 1 | 0 | 0 | 115.0 / 170.0 | 1.5 | 0.02 |
| 173 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 12 | 5 | 0 | 3 | 0 | 0 | 804.0 / 3102.0 | 3.9 | 0.89 |
| 135 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 12 | 4 | 0 | 0 | 0 | 0 | 1403.0 / 3056.0 | 2.2 | 0.96 |
