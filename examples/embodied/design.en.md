# Embodied pipeline proposal v1

[中文](design.zh-CN.md) | [English](design.en.md) · [Runbook and evidence](README.en.md)

## 1. Scope and decision ADR-E01

Turn a pinned capture and recipe into a traceable training release. The example implements a small single-tenant data path. Platform services, APIs and release policies below are independent proposals outside current Harness APIs.

**Keep Argo Server unchanged.** Console, Python SDK and Agent call the same data service API. It owns identity, catalogs, recipes, budgets and publication. Compile approved recipes into namespaced WorkflowTemplates. Submit referencing Workflows through the Kubernetes API. The controller schedules dependencies and pods execute operators. Argo Server offers UI, logs and APIs. Organizations with an Argo gateway may submit there. Use one submission route per request.

A server fork couples dataset lifetimes to engine upgrades. CRD labels lose lineage after workflow deletion. Independent catalogs require reconciliation. Watch and periodically query by namespace, name and UID, then rebuild from records, workflows and artifacts after missed events. Test disconnect and deletion with retained lineage. Prefect is an alternative lab entry using the same operators and manifests.

Sources include [Argo Server](https://argo-workflows.readthedocs.io/en/latest/argo-server/), [template references](https://argo-workflows.readthedocs.io/en/latest/workflow-templates/), [service accounts](https://argo-workflows.readthedocs.io/en/latest/service-accounts/), [loops](https://argo-workflows.readthedocs.io/en/latest/walk-through/loops/) and [Prefect pools](https://docs.prefect.io/v3/concepts/work-pools).

## 2. Catalogs and user journey

Five screens cover dataset filtering by entitlement, embodiment and scene with synchronized replay, operator versions and evidence, typed recipe editing with estimates, shard and rejection links into Argo, and review of distribution changes, annotations and releases. Prototype screens use mock data and approvals only.

Use PostgreSQL for the following records, OSS for payloads and OCI for images. Scope all unique and foreign keys by tenant. Store controlled object references and issue short-lived credentials at execution.

| Record | Unique key | Fields and constraints |
|---|---|---|
| OperatorVersion | name, version | Image digest, entry point, I/O and parameter schemas, CPU/GPU, egress, retry class and tests. Immutable after release |
| DatasetVersion | dataset, version | Manifest URI and digest, parents, license, calibration, splits, statistics and review |
| RecipeRevision | recipe, digest | Pinned nodes, ports, thresholds, prompt and model versions, budget and output contract |
| Build | request_id | Request digest, inputs, template, workflow UID, status, bill and output |
| ShardReceipt | build, node, shard, attempt | I/O digests, rows, rejections, duration, usage and error class |
| ReleaseAlias | dataset, alias | Version and revision for conditional promotion and rollback |

Proposed API sequence is POST /operators/versions for reviewed registration, POST /datasets/imports to pin inputs, POST /recipes/validate for types, access and cost, POST /builds with dataset version, recipe digest, bounded parameters and idempotency key only, GET /builds/{id} for shards and costs, and POST /releases conditional on prior version. Authenticate tenant identity. Replay equal requests and reject key conflicts. Never forward model-generated YAML, images, commands or mounts.

## 3. Operator and dataset contracts

The example pins a profile and three operators in catalog.json. argo.py reads CPU requests and fixes the DAG and image digest. pipeline.py executes the stages. Extending this static allowlist requires CLI, DAG, version and test changes. Production onboarding requires positive and negative fixtures, resource tests, image review, signing and publication. Check every edge for type, shape, unit, clock, action semantics and versions. Reject cycles and missing adapters. Reusable operators may use versioned WorkflowTemplates via templateRef.

See sample.py for source.json with profile arm-json-v1 and episodes containing id, scene, split and task. Each id.mcap holds one episode. State and command topics named state and command carry absolute two-joint JSON radians. Topic front carries 64×64 RGB PNG. All share nanosecond MCAP log_time. ROS 2 CDR, separate clocks and different control modes need adapters for message schemas, drift, calibration versions and action timing.

Plan pins checksums and rejects duplicate files and cross-split scenes. Prepare anchors at 10 Hz commands, uses only the latest nonfuture observation within 10 ms and checks order, dimensions, finite values and 0.3 rad target deviation. Thresholds are illustrative. Publish requires complete receipts, nonempty splits, verified bytes and counts and train-only action statistics. Known quality failures enter rejected. Corruption or parse errors fail the build. The version covers input plan, operator revision, accepted shards and statistics. A separate exporter converts custom Parquet to LeRobot v3.

## 4. Extending to the training lifecycle

| Stage | Candidate operators and data | Release check |
|---|---|---|
| Capture | ROSBag, MCAP, HDF5, RLDS, LeRobot, DROID and AgiBot samples | Rights, checksums, calibration, completeness |
| Alignment and QC | Camera sync, interpolation, drops, freezes, blur, idle, near duplicates and segmentation | Keep scenes, source clips and near-duplicate clusters together |
| Actions | Kinematics, absolute and delta transforms, grippers, retargeting, chunking, Open X-Embodiment | Replay frames, reachability and gripper direction |
| Annotation | Detection, tracking, masks, depth, VLM instructions and failure stages, Ego4D for context | Sample review, timestamps and uncertainty. Human video lacks robot control truth |
| Build | Deduplication, mixture, scene splits, train statistics, LeRobot/RLDS, PushT smoke test | Trainer readback, counts, label alignment and leakage |
| Simulation | RoboCasa, ManiSkill, Isaac Lab, lighting, material and physics randomization | Pin seeds, asset rights and synthetic provenance. Isolate evaluation assets |
| Training and evaluation | ACT, diffusion, VLA tuning, PPO, LIBERO regression | Pin model and environment, compare success, collisions, latency and failure clips on independent A/B instances |
| Hardware feedback | Reservation, health, approved experiments, failure mining and new captures | Local safety interlocks and emergency stops. Reconcile lost devices without automatic replay |

LLMs propose recipes or code for review. CPUs handle deterministic math, GPUs or Ray batch perception, and VLMs handle semantic cases. Cache by input digest, model, prompt, sampling and output contract. Reserve maximum charges and cap concurrency before dispatch. Settle from receipts and hold ambiguous charges for reconciliation. Publish reviewed annotations as child versions binding parent and label digests. Compare rules, specialists, hybrid and full VLM on the same human labels for misses, false removal, cost per usable hour and downstream success.

## 5. Reliability, scale and acceptance

The demo caps small episodes at 256 with four parallel tasks. Production shards by bytes and duration and passes bounded IDs via withParam in hierarchical batches. Use OSS for payloads and shared storage for hot data. Separate accounts, volumes, networks and quotas per tenant. Disallow arbitrary pod specs. Distinguish execution, template and release identities. The sample volume assumes trusted writers without tenant isolation.

Persist Build and outbox transactionally and derive a stable workflow name from the request. On timeout check name and request digest before binding UID. Cancellation blocks dispatch and release, requests engine stop and reconciles external jobs. Reuse verified shards only with matching input and code digests. Demo generateName is manual only. Write immutable objects, then independently verify coverage, rejection ratio, quality gates and rights. Register version and conditionally promote alias in one transaction. Reclaim orphans later. Argo success only signals job completion.

For future Harness integration use one Task for intent, an Execution pinning input and recipe and an ADK Run proposing a submission Action through the gateway. Persist intent before dispatch. Release resources while waiting, deduplicate updates by UID and state, and reconcile unknown effects on resume. Approve the precise release separately. Retain execution_seq ordering and forbid agent-controlled thresholds or a second loop.

Start with a real sample for clock and trainer readback. Test pod interruption, network loss, duplicate submission, access denial and rollback in isolation. Verify annotation budgets, human sampling and GPU throughput before simulation and approved hardware trials. Record cost per useful hour, queue and execution P95, rejection distribution, misses, duplicate billing and snapshot gaps. Block rollout on missing inputs, unresolved effects, leakage or unapproved release.
