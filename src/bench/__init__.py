"""Benchmarks and experiments. They write evidence, never published tables.

layout, skew, scale and the set-distribution helper run inside Spark through
src/main.py. duckdb_pipeline and mem_probe run with plain Python in the
container. stage_report runs on the host and reads the Spark history server.
"""
