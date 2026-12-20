#!/usr/bin/env bash
# Samples the Spark container's memory every 2 s while a job runs, so the
# timeline survives even if the kernel kills the job (exit 137).
#
#   docker compose exec -d spark bash src/bench/mem_sampler.sh OUT.tsv   (from the project folder)
#
# Needs cgroup v2 (the README's prerequisites): Docker Desktop and current Linux
# distributions use it. The script stops with a message if it is missing.
#   stop it with: docker compose exec spark pkill -f mem_sampler.sh
#
# Columns (MB): container total (cgroup memory.current), anonymous memory (not
# reclaimable), page cache (reclaimable), resident memory of the Java process(es)
# and of the Python process(es), and the cgroup's OOM-kill count so far.
set -euo pipefail
out="${1:?usage: mem_sampler.sh OUT.tsv}"
cg=/sys/fs/cgroup
[ -r "$cg/memory.current" ] || { echo "no cgroup v2 memory files under $cg" >&2; exit 1; }
echo -e "time\tcontainer_mb\tanon_mb\tfile_mb\tjava_rss_mb\tpython_rss_mb\toom_kills" > "$out"
while true; do
  cur=$(( $(cat "$cg/memory.current") / 1048576 ))
  anon=$(( $(awk '$1=="anon"{print $2}' "$cg/memory.stat") / 1048576 ))
  file=$(( $(awk '$1=="file"{print $2}' "$cg/memory.stat") / 1048576 ))
  java=$(ps -eo rss=,comm= | awk '$2=="java"{s+=$1} END{print int(s/1024)}')
  py=$(ps -eo rss=,comm= | awk '$2 ~ /^python/{s+=$1} END{print int(s/1024)}')
  kills=$(awk '$1=="oom_kill"{print $2}' "$cg/memory.events")
  echo -e "$(date -u +%H:%M:%S)\t$cur\t$anon\t$file\t$java\t$py\t$kills" >> "$out"
  sleep 2
done
