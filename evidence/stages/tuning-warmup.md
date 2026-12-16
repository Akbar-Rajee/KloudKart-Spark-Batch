### kk-rebuild `local-1797072696264` (tuning-warmup): wall clock not recorded (report taken before the history server had the whole app; the job time is in the run record and runtime report §3a)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 63 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 16 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 6 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 32 | 21 | 68 | 36 | 36 | 0 | 0 |
| events | 13 | 189 | 138 | 66 | 572 | 572 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 15 | 30 | 1 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 28 | 31 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 63 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 56 | 23 | 164 | 0 | 0 | 1183.0 / 32410.0 | 27.4 | 0.99 |
| 73 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 43 | 23 | 408 | 0 | 0 | 636.0 / 29056.0 | 45.7 | 0.99 |
| 75 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 30 | 0 | 0 | 408 | 0 | 25945.0 / 26164.0 | 1.0 | 0.89 |
| 81 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 9 | 0 | 0 | 0 | 0 | 4592.0 / 5577.0 | 1.2 | 0.98 |
| 169 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 7 | 0 | 14 | 0 | 0 | 4694.0 / 4722.0 | 1.0 | 0.84 |
| 65 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 4 | 7 | 0 | 0 | 164 | 0 | 6281.0 / 6472.0 | 1.0 | 0.93 |
| 165 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 6 | 0 | 1 | 0 | 0 | 1047.0 / 3011.0 | 2.9 | 0.82 |
| 168 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 326.0 / 330.0 | 1.0 | 0.05 |
| 211 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 2305.0 / 2312.0 | 1.0 | 0.44 |
| 167 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 5 | 0 | 0 | 0 | 0 | 1.0 / 1.0 | 1.0 | 0.00 |
| 171 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 1 | 0 | 780.0 / 780.0 | 1.0 | 0.04 |
| 213 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 0 | 0 | 17.0 / 17.0 | 1.0 | 0.00 |
