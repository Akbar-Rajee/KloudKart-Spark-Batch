### kk-rebuild `local-1797073301014` (tuning-2-no-aqe): wall clock not recorded (report taken before the history server had the whole app; the job time is in the run record and runtime report §3a)

Per phase (stage seconds overlap when stages run in parallel):

| phase | stages | tasks | stage s | input MB | shuffle write MB | shuffle read MB | spill mem MB | spill disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| publish | 11 | 14 | 0 | 0 | 0 | 0 | 0 | 0 |
| marts | 44 | 3672 | 108 | 1 | 98 | 98 | 0 | 0 |
| reconcile_and_quality_gate | 23 | 921 | 25 | 4 | 8 | 8 | 0 | 0 |
| finance_corrections | 22 | 2232 | 27 | 2 | 32 | 32 | 0 | 0 |
| order_lines | 9 | 818 | 31 | 34 | 80 | 80 | 0 | 0 |
| events | 14 | 10786 | 199 | 66 | 1,216 | 1,216 | 0 | 0 |
| reference | 4 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| discover_and_validate_sources | 1 | 4 | 1 | 0 | 0 | 0 | 0 | 0 |
| schema_migrations | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| (no phase) | 21 | 24 | 3 | 0 | 0 | 0 | 0 | 0 |

Slowest 12 stages:

| stage | phase | what | tasks | s | input MB | shuffle w MB | shuffle r MB | spill disk MB | task p50 / max ms | skew | cores busy |
|---:|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 30 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 293 | 60 | 23 | 243 | 0 | 0 | 395.0 / 14815.0 | 37.5 | 0.97 |
| 27 | events | parquet at NativeMethodAccessorImpl.java:0 | 9188 | 59 | 0 | 0 | 0 | 0 | 0.0 / 85.0 | - | 0.02 |
| 38 | events | overwrite at NativeMethodAccessorImpl.java:0 | 293 | 36 | 23 | 973 | 0 | 0 | 163.0 / 10162.0 | 62.3 | 0.99 |
| 39 | events | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 29 | 0 | 0 | 973 | 0 | 1.0 / 14330.0 | 14330.0 | 0.94 |
| 113 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 24 | 0 | 6 | 3 | 0 | 63.0 / 254.0 | 4.0 | 0.16 |
| 109 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 6 | 13 | 0 | 32 | 0 | 0 | 4803.0 / 5089.0 | 1.1 | 0.47 |
| 45 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 11 | 0 | 43 | 37 | 0 | 167.0 / 1065.0 | 6.4 | 0.93 |
| 44 | order_lines | overwrite at NativeMethodAccessorImpl.java:0 | 7 | 11 | 0 | 37 | 0 | 0 | 5534.0 / 10128.0 | 1.8 | 0.98 |
| 31 | events | localCheckpoint at NativeMethodAccessorImpl.java:0 | 200 | 10 | 0 | 0 | 243 | 0 | 113.0 / 1143.0 | 10.1 | 0.92 |
| 110 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 8 | 0 | 31 | 32 | 0 | 113.0 / 505.0 | 4.5 | 0.91 |
| 84 | reconcile_and_quality_gate | first at /home/jovyan/work/kloudkart/dq.py:197 | 12 | 8 | 0 | 0 | 0 | 0 | 2558.0 / 5257.0 | 2.1 | 0.98 |
| 141 | marts | overwrite at NativeMethodAccessorImpl.java:0 | 200 | 7 | 0 | 0 | 0 | 0 | 62.0 / 298.0 | 4.8 | 0.57 |
