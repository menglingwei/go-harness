# Embodied training data · standalone reference v1

[中文](README.md) | [English](README.en.md) · [Research and testing](research.en.md)

![MCAP alignment and accepted trajectories](alignment.png)

This example changes no Harness release, production contract or permission. Run the offline demo and see the [design and rollout gates](design.en.md). Start at repository root, then stay in this directory. Use Python 3.11.

## 1. Reproduce locally

```sh
cd examples/embodied
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-tools.txt
sh demo.sh
python -m unittest -v
```

Expect four accepted episodes and one stale_state in work/demo/run/manifest.json, with 40 frames per split. Use a fresh path such as `sh demo.sh work/second`. To test replay use `python pipeline.py local work/demo/raw work/demo/run`. Conflicts fail. Use a new directory for changed inputs, code or configuration. The synthetic data are linear. Least squares behavior cloning checks consumption only.

## 2. Choose Prefect or Argo

```sh
python -m pip install -r requirements-prefect.txt
PREFECT_SERVER_ANALYTICS_ENABLED=false python prefect_flow.py work/demo/raw work/prefect
cmp work/demo/run/manifest.json work/prefect/manifest.json
```

Use an isolated Prefect profile with no remote API for the temporary server. Four threads share local paths. Production deployments use work pools and shared storage with separate GPU deployments. Give one scheduler retry ownership.

Install the Argo controller and CRDs first. Ensure it watches namespace embodied and nodes can pull the image. Provision arm-data there as a multi-node writable POSIX PVC supporting hard links and writes by UID/GID 10001. Object mounts without hard links are incompatible. Build for the node platform, replace the example registry and obtain the pushed digest.

```sh
export REPO=registry.example.com/team/arm
docker build -t "$REPO:v1" .
docker push "$REPO:v1"
export IMAGE="$(docker inspect --format '{{index .RepoDigests 0}}' "$REPO:v1")"
sh render.sh
curl -fL https://raw.githubusercontent.com/argoproj/argo-workflows/v4.1.8/api/jsonschema/schema.json -o work/schema.json
python verify_argo.py work/schema.json
kubectl config current-context
kubectl -n embodied get pvc arm-data
kubectl apply -f work/argo/rbac.yaml
kubectl create -f work/argo/template.yaml
kubectl create --dry-run=server -f work/argo/workflow.yaml
kubectl create -f work/argo/workflow.yaml -o custom-columns=NAME:.metadata.name,UID:.metadata.uid
kubectl -n embodied get workflows -w
```

verify_argo.py checks both object types with a dummy digest and runs container arguments locally. Also dry-run the rendered workflow against the server. Reuse existing content-named templates. Each workflow create starts a new run. Query before retrying an ambiguous response. Inspect failures with `kubectl -n embodied describe workflow NAME`. Read /data/runs/UID from a workstation mounting the volume. PVCs and releases persist. Clean up only your workflow and unreferenced templates.

For custom inputs stage /data/sources/batch01, run `DATASET=batch01 sh render.sh work/batch01` and use that directory's template and workflow. The name demo is reserved. Set NAMESPACE and CLAIM for alternative installations. A trusted service selects these in production.

## 3. OSS, annotation and LeRobot

Run these separately on a volume-mounted workstation. Supply HTTPS OSS_ENDPOINT, OSS_BUCKET, OSS_ACCESS_KEY_ID, OSS_ACCESS_KEY_SECRET and OSS_SESSION_TOKEN through short-lived credentials for oss2 2.19.1. SOURCE_SHA pins source.json and each episode needs its MCAP sha256. Use an isolated bucket prefix supporting overwrite protection. Test conflicts in a sandbox bucket. Uploads use version paths with manifest last. This small example buffers each file.

```sh
python storage.py fetch raw/batch01 /data/sources/batch01 --sha256 "$SOURCE_SHA"
python storage.py push curated/arm "/data/runs/$RUN_UID"
```

`python label.py work/demo/run arm-0 --model qwen-vl-plus` is offline by default. For approved data only, set DASHSCOPE_API_KEY, choose a Beijing model supporting images and JSON and append `--online` to send the first, middle and last frames plus task text. Review results separately under review. Reconcile pending requests with provider receipts and usage. Cross-run deduplication, budgets and approvals belong in the production gateway.

Use a separate Python 3.11 environment for optional image-based LeRobot export to a fresh directory. Train and val are separate. Normalize with train statistics only. Read back with the matching library before registering a release.

```sh
python3.11 -m venv .venv-export
.venv-export/bin/python -m pip install -r requirements.txt lerobot==0.4.3
.venv-export/bin/python consume.py work/demo/run --lerobot work/lerobot
```

## 4. Evidence

Local, Prefect 3.4.25 and locally simulated container commands after Argo v4.1.8 schema validation produced version `4768f56c60f1cf30c7ae2e715ec23842088f68c4868d842fc42b158e2e58a135`. Six tests passed with in-memory OSS and injected model timeout. The initial offline run used no Docker daemon. See the subsequent kind test below. Real OSS, Model Studio, LeRobot export, production scale and hardware remain unverified. One ephemeral Prefect shutdown logged cancellation during cleanup. The subsequent full run exited normally.

## 5. Local kind deployment

Podman hosts kind-kind-cluster. Helm lab uses argo-workflows 2.0.22 with kind/argo-values.yaml (Argo v4.1.8, namespace embodied). Prefect 3.4.25 and its persistent flow runner use embodied-prefect. kind/lab.yaml supplies server and storage. Single-node RWO volumes, SQLite, Argo server auth and local HTTP assume a trusted development cluster. The Argo CRDs are cluster-wide. No external ingress.

Run `sh kind/ui.sh` if forwarding ends. Open [Argo](http://127.0.0.1:2746/workflows/embodied) or [Prefect](http://127.0.0.1:4200/deployments). Submit template arm-build-444e10e50914b815 or run arm-training-data/kind-demo. Each run writes a new directory. The Prefect runner uses flow.serve with concurrency one and four task threads, no Kubernetes worker pool. Results live under /runs/<flow-run-id>/dataset on arm-runs. Argo writes /data/runs/<workflow-uid> on arm-data.

Argo arm-run-p5m4p succeeded and Prefect 2738e7cb-03dd-41b6-934b-19ecdc2bced4 completed with matching version 9a2e2fc0b2c88cc58a42a790ab00157bc8482d21fd48a33cb4bedf4e5a163349. File hashes differ from macOS. All 80 decoded images and corresponding row fields matched. Runner image digest in kind/runner.yaml belongs to this local registry. Rebuild localhost/arm-lab:v1 first, then use podman build -f kind/Runner.Dockerfile, push both to the local registry and replace digests on rebuild.
