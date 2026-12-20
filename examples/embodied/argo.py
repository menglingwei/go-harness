"""Render namespaced resources. No credentials or cluster writes here."""

import argparse
import re
import yaml
from pipeline import CAT, digest, encode, identifier

API = "argoproj.io/v1alpha1"
SA = "arm-runner"
RUN = "/data/runs/{{workflow.uid}}"


def resource(kind, name, **fields):
    api = {
        "ServiceAccount": "v1",
        "Role": "rbac.authorization.k8s.io/v1",
        "RoleBinding": "rbac.authorization.k8s.io/v1",
    }.get(kind, API)
    return dict(apiVersion=api, kind=kind, metadata={"name": name}, **fields)


def rbac(namespace):
    group = "rbac.authorization.k8s.io"
    return [
        resource("ServiceAccount", SA),
        resource(
            "Role",
            SA,
            rules=[
                dict(
                    apiGroups=["argoproj.io"],
                    resources=["workflowtaskresults"],
                    verbs=["create", "patch"],
                )
            ],
        ),
        resource(
            "RoleBinding",
            SA,
            roleRef=dict(apiGroup=group, kind="Role", name=SA),
            subjects=[dict(kind="ServiceAccount", name=SA, namespace=namespace)],
        ),
    ]


def render(image, claim, dataset):
    if not re.fullmatch(r"[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}", image):
        raise ValueError("pin the pushed image by digest")
    identifier(dataset)
    if not re.fullmatch("[a-z0-9][a-z0-9-]*[a-z0-9]", claim):
        raise ValueError("invalid PVC")
    src = RUN + "/raw" if dataset == "demo" else "/data/sources/" + dataset
    mount = [dict(name="data", mountPath="/data")]

    def container(args, cpu):
        return dict(
            image=image,
            command=["python"],
            args=args,
            volumeMounts=mount,
            securityContext=dict(
                allowPrivilegeEscalation=False, capabilities={"drop": ["ALL"]}
            ),
            resources=dict(
                requests=dict(cpu=cpu, memory="256Mi"), limits=dict(memory="1Gi")
            ),
        )

    templates = []
    for op, config in CAT["operators"].items():
        args = ["pipeline.py", op, src, RUN]
        t = dict(name=op)
        if op == "plan":
            if dataset == "demo":
                t["initContainers"] = [
                    dict(name="fixture", **container(["sample.py", src], "250m"))
                ]
            args += ["--fanout", "/data/runs/{{workflow.uid}}/keys.json"]
            t["outputs"] = {
                "parameters": [
                    dict(name="keys", valueFrom={"path": RUN + "/keys.json"})
                ]
            }
        if op == "prepare":
            t["inputs"] = {"parameters": [dict(name="key")]}
            args += ["--key", "{{inputs.parameters.key}}"]
            t["retryStrategy"] = {"limit": "2", "retryPolicy": "OnError"}
        t["container"] = container(args, config["cpu"])
        templates.append(t)
    tasks = [
        dict(name="plan", template="plan"),
        dict(
            name="prepare",
            template="prepare",
            dependencies=["plan"],
            withParam="{{tasks.plan.outputs.parameters.keys}}",
            arguments={"parameters": [dict(name="key", value="{{item}}")]},
        ),
        dict(name="publish", template="publish", dependencies=["prepare"]),
    ]
    templates.append(dict(name="build", dag=dict(tasks=tasks)))
    spec = dict(
        entrypoint="build",
        templates=templates,
        serviceAccountName=SA,
        parallelism=4,
        securityContext=dict(
            runAsNonRoot=True, runAsUser=10001, runAsGroup=10001, fsGroup=10001
        ),
        volumes=[dict(name="data", persistentVolumeClaim=dict(claimName=claim))],
    )
    name = "arm-build-" + digest(encode(spec))[:16]
    template = resource("WorkflowTemplate", name, spec=spec)
    workflow = dict(
        apiVersion=API,
        kind="Workflow",
        metadata=dict(generateName="arm-run-"),
        spec=dict(workflowTemplateRef=dict(name=name)),
    )
    return template, workflow


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=["rbac", "template", "workflow"])
    parser.add_argument("--namespace", default="embodied")
    parser.add_argument("--image")
    parser.add_argument("--claim", default="arm-data")
    parser.add_argument("--dataset", default="demo")
    a = parser.parse_args()
    docs = (
        rbac(a.namespace)
        if a.kind == "rbac"
        else [render(a.image, a.claim, a.dataset)[int(a.kind == "workflow")]]
    )
    for doc in docs:
        doc["metadata"]["namespace"] = a.namespace
    print(yaml.safe_dump_all(docs, sort_keys=False))
