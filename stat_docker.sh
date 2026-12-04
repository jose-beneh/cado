#!/usr/bin/env bash

{
  printf "CONTAINER\tCPU%%\tMEM USAGE / LIMIT\tMEM%%\tNET I/O\tGPU VRAM\tGPU%%\n"
  nvidia_pids=$(nvidia-smi --query-compute-apps=pid,used_memory --format=csv,noheader,nounits 2>/dev/null)
  gpu_util=$(nvidia-smi --query-gpu=utilization.gpu --format=csv,noheader,nounits 2>/dev/null | head -n1)

  docker stats --no-stream --format "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}|{{.NetIO}}" | while IFS="|" read -r name cpu mem memp net; do
    c_pids=$(docker top "$name" -eo pid 2>/dev/null | tail -n +2)
    vram=0
    for pid in $c_pids; do
      m=$(echo "$nvidia_pids" | awk -F", " -v p="$pid" '$1==p {sum+=$2} END {print sum+0}')
      vram=$((vram + m))
    done
    if [ "$vram" -gt 0 ]; then
      gpu_str="${vram} MiB\t${gpu_util}%"
    else
      gpu_str="0 MiB\t0%"
    fi
    printf "%s\t%s\t%s\t%s\t%s\t%b\n" "$name" "$cpu" "$mem" "$memp" "$net" "$gpu_str"
  done
} | column -t -s $'\t'

