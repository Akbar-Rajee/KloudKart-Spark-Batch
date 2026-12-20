> **Incomplete event log:** this run was killed, so the history server
> never saw it finish. The tables cover only the stages that completed
> before the kill; the run's total duration is not known from Spark.

### kk-rebuild `local-1797672056506` (x3-full-rebuild-killed-2026-12-19): wall clock unknown (run killed)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| order_lines | 8 | 54 | 249 | 2,068 | 574 | 0 | 0 | 0 |
| events | 28 | 1148 | 3,914 | 205 | 15,572 | 15,572 | 90,563 | 2,971 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 76 | events | overwrite at NativeMethodAccessorImpl.java:0 | 64 | 1,852 | 0 | 0 | 13,568 | 0 | 73207.0 / 97571.0 | 1.3 | 0.59 |
| 74 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 265 | 905 | 71 | 13,568 | 0 | 0 | 2456.0 / 97665.0 | 39.8 | 1.00 |
| 40 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 265 | 809 | 71 | 1,887 | 0 | 558 | 2096.0 / 74402.0 | 35.5 | 1.00 |
| 42 | events | count at NativeMethodAccessorImpl.java:0 | 64 | 258 | 0 | 0 | 1,887 | 2,414 | 15730.0 / 22500.0 | 1.4 | 0.99 |
| 90 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:239 | 10 | 200 | 0 | 0 | 0 | 0 | 67460.0 / 141707.0 | 2.1 | 0.98 |
| 82 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 36 | 0 | 62 | 0 | 0 | 17762.0 / 35502.0 | 2.0 | 0.63 |
| 94 | order_lines | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 10 | 33 | 1,033 | 574 | 0 | 0 | 15274.0 / 17497.0 | 1.1 | 0.96 |
| 64 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 5 | 18 | 0 | 55 | 0 | 0 | 13232.0 / 17939.0 | 1.4 | 0.78 |
| 87 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:239 | 17 | 9 | 3 | 0 | 0 | 0 | 288.0 / 7277.0 | 25.3 | 0.95 |
| 81 | events | $anonfun$withThreadLocalCaptured$2 at CompletableFuture.java | 64 | 8 | 9 | 0 | 0 | 0 | 317.0 / 1238.0 | 3.9 | 0.93 |
| 84 | events | overwrite at NativeMethodAccessorImpl.java:0 | 1 | 7 | 0 | 0 | 62 | 0 | 6655.0 / 6655.0 | 1.0 | 0.25 |
| 91 | order_lines | collect at /home/jovyan/work/src/kloudkart/orders.py:239 | 10 | 6 | 1,033 | 0 | 0 | 0 | 2793.0 / 3130.0 | 1.1 | 0.96 |
