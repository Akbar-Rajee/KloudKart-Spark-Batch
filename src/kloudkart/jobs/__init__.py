"""The jobs behind `python kk.py <command>`.

Each module has a `register(subparsers, common)` function that adds its
commands to src/main.py. Every command's handler takes the parsed arguments
and returns an exit code.
"""
