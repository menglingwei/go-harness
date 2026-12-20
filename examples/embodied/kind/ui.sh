#!/bin/sh
set -eu
kubectl --context kind-kind-cluster -n embodied port-forward --address 127.0.0.1 svc/lab-argo-workflows-server 2746:2746 &
argo_pf=$!
kubectl --context kind-kind-cluster -n embodied-prefect port-forward --address 127.0.0.1 svc/prefect 4200:4200 &
prefect_pf=$!
trap 'kill "$argo_pf" "$prefect_pf" 2>/dev/null || true' EXIT
trap 'exit 0' INT TERM
wait
