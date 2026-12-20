#!/bin/sh
set -eu
cd "$(dirname "$0")"
root=${1:-work/demo}
if [ -e "$root" ]; then
    echo "Use a fresh output path: $root" >&2
    exit 1
fi
python sample.py "$root/raw"
python pipeline.py local "$root/raw" "$root/run"
python consume.py "$root/run"
python label.py "$root/run" arm-0 --model qwen-vl-plus
