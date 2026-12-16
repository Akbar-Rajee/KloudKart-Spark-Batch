### kk-rebuild `local-1797073708925` (tuning-3-partitions-only): wall clock not recorded (report taken before the history server had the whole app; the job time is in the run record and runtime report §3a)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 44 | 936 | 76 | 1 | 81 | 81 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 292 | 23 | 4 | 8 | 8 | 0 | 0 |
| finance_corrections | 22 | 560 | 11 | 1 | 31 | 31 | 0 | 0 |
| order_lines | 9 | 210 | 25 | 34 | 76 | 76 | 0 | 0 |
| events | 14 | 10026 | 180 | 65 | 1,206 | 1,206 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 27 | events | parquet at NativeMethodAccessorImpl.java:0 | 9188 | 56 | 0 | 0 | 0 | 0 | 0.0 / 51.0 | - | 0.02 |
| 30 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 293 | 53 | 23 | 233 | 0 | 0 | 344.0 / 14210.0 | 41.3 | 0.97 |
| 38 | events | overwrite at NativeMethodAccessorImpl.java:0 | 293 | 37 | 23 | 973 | 0 | 0 | 113.0 / 13331.0 | 118.0 | 0.99 |
| 39 | events | overwrite at NativeMethodAccessorImpl.java:0 | 48 | 26 | 0 | 0 | 973 | 0 | 1.0 / 10328.0 | 10328.0 | 0.94 |
| 109 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 6 | 13 | 0 | 32 | 0 | 0 | 4966.0 / 4994.0 | 1.0 | 0.50 |
| 44 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 7 | 12 | 0 | 35 | 0 | 0 | 7008.0 / 10597.0 | 1.5 | 0.96 |
| 112 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 4 | 10 | 0 | 1 | 0 | 0 | 87.0 / 88.0 | 1.0 | 0.01 |
| 108 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 12 | 10 | 0 | 3 | 0 | 0 | 1479.0 / 3196.0 | 2.2 | 0.49 |
| 84 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 12 | 8 | 0 | 0 | 0 | 0 | 1826.0 / 5856.0 | 3.2 | 0.97 |
| 31 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 48 | 7 | 0 | 0 | 233 | 0 | 399.0 / 2606.0 | 6.5 | 0.97 |
| 45 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 48 | 7 | 0 | 41 | 35 | 0 | 435.0 / 1551.0 | 3.6 | 0.97 |
| 78 | reconcile_and_quality_gate | collect at /home/jovyan/work/kloudkart/dq.py:85 | 12 | 6 | 0 | 0 | 0 | 0 | 1891.0 / 2440.0 | 1.3 | 0.98 |
