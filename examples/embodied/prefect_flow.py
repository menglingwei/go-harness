import sys
from pathlib import Path
from prefect import flow, task
from prefect.task_runners import ThreadPoolTaskRunner
from pipeline import plan, prepare, publish


@flow(name="embodied", task_runner=ThreadPoolTaskRunner(max_workers=4))
def build(source, run):
    keys = task(plan)(source, run)
    worker = task(prepare)
    futures = [worker.submit(source, run, key) for key in keys]
    for future in futures:
        future.result()
    return task(publish)(run)["version"]


if __name__ == "__main__":
    print(build(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve()))
