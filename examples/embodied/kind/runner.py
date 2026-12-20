from pathlib import Path
from prefect import flow
from prefect.runtime import flow_run

from prefect_flow import build
from sample import generate


@flow(name="arm-training-data", log_prints=True)
def run_demo():
    root = Path("/runs") / str(flow_run.id)
    generate(root / "raw")
    version = build(root / "raw", root / "dataset")
    print("Dataset version", version)
    return version


if __name__ == "__main__":
    run_demo.serve(name="kind-demo", limit=1)
