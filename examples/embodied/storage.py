"""Move pinned source files and completed snapshots across a POSIX / OSS boundary."""

import argparse
import json
import os
from pathlib import Path
from pipeline import commit, checked_table, digest, identifier, read, snapshot


def fetch(bucket, prefix, directory, sha):
    data = bucket.get_object(prefix + "/source.json").read()
    if digest(data) != sha:
        raise ValueError("source manifest mismatch")
    for item in json.loads(data)["episodes"]:
        name = identifier(item["id"]) + ".mcap"
        blob = bucket.get_object(prefix + "/" + name).read()
        if digest(blob) != item["sha256"]:
            raise ValueError("raw checksum mismatch")
        commit(directory / name, blob)
    commit(directory / "source.json", data)


def push(bucket, prefix, run):
    import oss2

    m = snapshot(run)
    dest = prefix + "/" + read(run / "manifest.json")["version"]

    def put(name, data):
        key = dest + "/" + name
        try:
            bucket.put_object(key, data, headers={"x-oss-forbid-overwrite": "true"})
        except oss2.exceptions.ServerError as exc:
            if exc.status != 409:
                raise
        if bucket.get_object(key).read() != data:
            raise ValueError("remote conflict " + name)

    for key, entry in m["accepted"].items():
        checked_table(run, key, entry)
        name = key + ".parquet"
        blob = (run / name).read_bytes()
        if digest(blob) != entry["sha256"]:
            raise ValueError("changed before upload")
        put(name, blob)
    put("plan.json", (run / "plan.json").read_bytes())
    put("manifest.json", (run / "manifest.json").read_bytes())
    return dest


if __name__ == "__main__":
    import oss2

    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["fetch", "push"])
    p.add_argument("prefix")
    p.add_argument("directory", type=Path)
    p.add_argument("--sha256")
    args = p.parse_args()
    auth = oss2.StsAuth(
        os.environ["OSS_ACCESS_KEY_ID"],
        os.environ["OSS_ACCESS_KEY_SECRET"],
        os.environ["OSS_SESSION_TOKEN"],
    )
    bucket = oss2.Bucket(auth, os.environ["OSS_ENDPOINT"], os.environ["OSS_BUCKET"])
    if args.mode == "fetch":
        fetch(bucket, args.prefix, args.directory, args.sha256)
    else:
        print(push(bucket, args.prefix, args.directory))
