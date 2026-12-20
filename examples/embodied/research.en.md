# From capture to training set · research and testing

[中文](research.md) · [English](research.en.md) · [Runbook](README.en.md) · [Design](design.en.md)

## A practical test of the architecture

Five demonstrations arrive. One joint observation precedes its command by 20 ms. A successful build should expose four episodes to training and retain a rejection reason for the fifth without contaminating statistics. If the fifth task disappears, block the entire release. These outcomes separate a measured quality failure from a missing computation.

![Command alignment and accepted trajectories](alignment.png)

Left: maximum matched state age from MCAP, with a 10 ms experimental limit. Right: shoulder angles read back from published shards. Blue is training, green is validation. Each episode has 20 frames. Synthetic linear motion does not establish robot noise, difficulty or a universal limit.

## Choosing an engine

| Decision | Argo Workflows | Prefect |
|---|---|---|
| Unit | Container template with step-specific image and resources | Python flow and task with dynamic branches |
| This lab | Seven pods for plan, five prepares and publish | Persistent runner with four threads for five prepares in a subflow |
| Scaling | Shard by duration and bytes, cap concurrency and batch GPU inference | Separate deployment infrastructure via work pools and isolate GPU jobs explicitly |
| Risk | Pod startup and storage overhead for tiny tasks | Shared process memory and local paths |

Prefer Prefect for rapid Python iteration and Argo for batch isolation on existing Kubernetes. Assign one retry owner. See [Argo templates](https://argo-workflows.readthedocs.io/en/latest/workflow-templates/), [loops](https://argo-workflows.readthedocs.io/en/latest/walk-through/loops/), [Prefect concurrency](https://docs.prefect.io/v3/how-to-guides/workflows/run-work-concurrently) and [work pools](https://docs.prefect.io/v3/concepts/work-pools). This lab does not control cold starts, cache or hardware for performance ranking.

## Selecting data and operators

| Research question | Data or tool | First check |
|---|---|---|
| Can the trainer consume it? | [PushT](https://huggingface.co/datasets/lerobot/pusht) and [LeRobot v3](https://huggingface.co/docs/lerobot/lerobot-dataset-v3) | Episode offsets, video indices, action shapes and statistics |
| Are captures reliable? | [DROID](https://droid-dataset.github.io/) | Multi-view alignment, calibration revision and commands |
| How does bimanual processing scale? | [AgiBot World](https://github.com/OpenDriveLab/AgiBot-World) | Arm order, gripper convention and duration-based partitioning |
| Can embodiments be mixed? | [Open X-Embodiment](https://robotics-transformer-x.github.io/) and [Octo](https://github.com/octo-models/octo) | Absolute versus delta actions, frames, units, control modes and weights |
| Does generalization improve? | [LIBERO](https://huggingface.co/docs/lerobot/libero) and [RoboCasa](https://robocasa.ai/) | Pin tasks, seeds and environments and isolate test assets |
| How can human video help? | [EPIC-KITCHENS](https://epic-kitchens.github.io/2020-100) and [Cosmos Curator](https://github.com/NVIDIA/cosmos-curator) | Action semantics, deduplication and interval labels. No direct robot joint truth |

These are candidates. The demo reads a custom MCAP profile only. Verify version-specific access, licenses, derivatives and redistribution. Replay one episode to validate units and action direction before batch conversion.

## What models can replace

Decompose grasp failure into observable facts. Check timestamps and joint limits numerically, track movement with vision, and use a VLM for semantic errors such as choosing the wrong cup. Return unknown when three frames cannot establish slippage. Validate proposed filters on independently labeled data before enabling them.

Compare rules, specialist vision, hybrid routing and full VLM on the same double-reviewed set. Report false rejection, missed defects, review fraction and cost per accepted hour by scene. Divide decode, inference, storage and labor cost by accepted duration. Retest a frozen simulation suite to measure policy impact.

## Test sequence and failure criteria

Create a Python 3.11 environment with requirements-tools.txt per the runbook. Run from examples/embodied using a fresh demo directory.

 ```sh
sh demo.sh
python -m unittest -v
python -m pip install matplotlib==3.10.6
python plot_demo.py work/demo
python -m pip install -r requirements-prefect.txt
PREFECT_SERVER_ANALYTICS_ENABLED=false python prefect_flow.py work/demo/raw work/prefect
cmp work/demo/run/manifest.json work/prefect/manifest.json
```

1. Verify four accepted episodes, arm-4 rejected as stale_state and train action means of 0.26 and 0.095 rad. Replaying identical inputs must preserve the release.
2. Inspect [six tests](test_pipeline.py) for tampering, scene leakage, missing receipts, drift, simulated OSS publication order, uncertain billing and template validation. A timeout must not trigger another inference call.
3. In kind, follow the [runbook](README.en.md) and inspect both manifests. Compare bytes in a fixed environment. If hashes differ across platforms, compare decoded pixels, state, action, timestamps and split independently. The same logical rows do not grant interchangeability of snapshot IDs.
4. Before production, inject pod loss and interrupted uploads, submit duplicate requests, revoke a dataset entitlement and test conditional rollback. Independently verify cloud receipts, real trainer readback and hardware safety. These are outstanding acceptance tests.
