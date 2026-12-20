#!/bin/sh
set -eu
cd "$(dirname "$0")"
: "${IMAGE:?Set IMAGE to a pushed image reference with @sha256 digest}"
dest=${1:-work/argo}
mkdir -p "$dest"
for kind in rbac template workflow; do
    python argo.py "$kind" --image "$IMAGE" --claim "${CLAIM:-arm-data}" \
        --namespace "${NAMESPACE:-embodied}" --dataset "${DATASET:-demo}" > "$dest/$kind.yaml"
done
