"""Validate the generated objects and execute the rendered container arguments locally."""

import subprocess
import sys
from pathlib import Path
import tempfile

from jsonschema import Draft202012Validator
from pipeline import read
from argo import render

schema = read(Path(sys.argv[1]))
template, wf = render("registry.example/arm@sha256:" + "0" * 64, "arm-data", "demo")
for doc in [template, wf]:
    schema["$ref"] = "#/definitions/io.argoproj.workflow.v1alpha1." + doc["kind"]
    Draft202012Validator(schema).validate(doc)

with tempfile.TemporaryDirectory() as tmp:

    def resolve(value, key=""):
        return (
            value.replace("/data/", tmp + "/")
            .replace("{{workflow.uid}}", "demo-uid")
            .replace("{{inputs.parameters.key}}", key)
        )

    def invoke(container, key=""):
        subprocess.run(
            [sys.executable, *[resolve(v, key) for v in container["args"]]],
            check=True,
            stdout=subprocess.DEVNULL,
        )

    templates = {t["name"]: t for t in template["spec"]["templates"]}
    plan = templates["plan"]
    invoke(plan["initContainers"][0])
    invoke(plan["container"])
    keys = read(Path(resolve(plan["outputs"]["parameters"][0]["valueFrom"]["path"])))
    for key in keys:
        invoke(templates["prepare"]["container"], key)
    invoke(templates["publish"]["container"])
    manifest = read(Path(tmp) / "runs/demo-uid/manifest.json")
    if len(manifest["accepted"]) != 4 or manifest["rejected"] != {
        "arm-4": "stale_state"
    }:
        raise RuntimeError("unexpected release")
    print(manifest["version"])
