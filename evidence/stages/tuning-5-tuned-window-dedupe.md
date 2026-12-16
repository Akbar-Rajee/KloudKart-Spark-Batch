### kk-rebuild `local-1797074263475` (tuning-5-tuned-window-dedupe): wall clock not recorded (report taken before the history server had the whole app; the job time is in the run record and runtime report §3a)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 48 | 284 | 60 | 1 | 23 | 23 | 0 | 0 |
| reconcile_and_quality_gate | 24 | 97 | 13 | 4 | 6 | 6 | 0 | 0 |
| finance_corrections | 21 | 42 | 8 | 1 | 5 | 5 | 0 | 0 |
| order_lines | 10 | 31 | 19 | 68 | 36 | 36 | 0 | 0 |
| events | 10 | 178 | 162 | 46 | 990 | 990 | 5,637 | 702 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 47 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 52 | 0 | 426 | 564 | 702 | 44317.0 / 44505.0 | 1.0 | 0.89 |
| 40 | events | collect at /home/jovyan/work/kloudkart/pipeline.py:121 | 78 | 43 | 23 | 0 | 0 | 0 | 1021.0 / 19566.0 | 19.2 | 0.98 |
| 45 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 78 | 40 | 23 | 564 | 0 | 0 | 581.0 / 27477.0 | 47.3 | 0.99 |
| 50 | events | overwrite at NativeMethodAccessorImpl.java:0 | 5 | 26 | 0 | 0 | 426 | 0 | 22208.0 / 23220.0 | 1.0 | 0.90 |
| 144 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 6 | 11 | 0 | 14 | 0 | 0 | 4068.0 / 4373.0 | 1.1 | 0.46 |
| 56 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 8 | 9 | 0 | 0 | 0 | 0 | 4742.0 / 5739.0 | 1.2 | 0.97 |
| 142 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 13 | 7 | 0 | 1 | 0 | 0 | 815.0 / 3843.0 | 4.7 | 0.80 |
| 143 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 115.0 / 120.0 | 1.0 | 0.02 |
| 186 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 5 | 0 | 0 | 0 | 0 | 1534.0 / 1538.0 | 1.0 | 0.32 |
| 104 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 13 | 4 | 0 | 0 | 0 | 0 | 684.0 / 2791.0 | 4.1 | 0.95 |
| 188 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 1 | 4 | 0 | 0 | 0 | 0 | 17.0 / 17.0 | 1.0 | 0.00 |
| 185 | marts | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 4 | 4 | 0 | 0 | 0 | 0 | 3521.0 / 3530.0 | 1.0 | 0.77 |
