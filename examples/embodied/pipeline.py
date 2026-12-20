"""One operator implementation shared by local, Prefect and Argo entry points."""

import argparse
import hashlib
import io
import json
import os
import re
import tempfile
from bisect import bisect_right
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from mcap.reader import make_reader
from PIL import Image

HERE = Path(__file__).resolve().parent
CAT = json.loads((HERE / "catalog.json").read_text())


def digest(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return json.dumps(
        value, sort_keys=True, allow_nan=False, ensure_ascii=False
    ).encode()


def read(path):
    return json.loads(path.read_bytes())


def commit(path, data):
    """Publish a complete file only once on a POSIX volume with hard links."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(data)
    try:
        try:
            os.link(f.name, path)
        except FileExistsError:
            if path.read_bytes() != data:
                raise ValueError(f"immutable conflict {path}")
    finally:
        os.unlink(f.name)


def identifier(key):
    if not isinstance(key, str) or not re.fullmatch("[a-z0-9][a-z0-9_-]{0,62}", key):
        raise ValueError("invalid id")
    return key


def revision():
    return digest(
        encode(CAT)
        + Path(__file__).read_bytes()
        + (HERE / "requirements.txt").read_bytes()
    )


def plan(src, run):
    source = read(src / "source.json")
    if source["profile"] != CAT["profile"]:
        raise ValueError("unknown robot profile")
    scenes, items, seen = {}, {}, set()
    for item in source["episodes"]:
        key = identifier(item["id"])
        scene = identifier(item["scene"])
        split = item["split"]
        if split not in ("train", "val") or scenes.setdefault(scene, split) != split:
            raise ValueError("invalid split or scene leakage")
        if not isinstance(item["task"], str) or not item["task"].strip():
            raise ValueError("missing task")
        checksum = digest((src / f"{key}.mcap").read_bytes())
        if key in items or checksum in seen:
            raise ValueError("duplicate episode")
        seen.add(checksum)
        items[key] = dict(item, sha256=checksum)
    if not 1 <= len(items) <= 256:
        raise ValueError("demo supports 1..256 episodes")
    commit(run / "plan.json", encode(dict(revision=revision(), episodes=items)))
    return sorted(items)


def load_plan(run):
    p = read(run / "plan.json")
    if p["revision"] != revision():
        raise ValueError("operator drift")
    return p


class Reject(ValueError):
    pass


def align(data):
    streams = {"front": [], "state": [], "command": []}
    for _, channel, m in make_reader(
        io.BytesIO(data), validate_crcs=True
    ).iter_messages(log_time_order=False):
        topic = channel.topic
        if topic not in streams:
            continue
        series = streams[topic]
        if series and m.log_time <= series[-1][0]:
            raise Reject("non_monotonic")
        if topic == "front":
            with Image.open(io.BytesIO(m.data)) as image:
                if (
                    image.format != "PNG"
                    or image.size != (64, 64)
                    or image.mode != "RGB"
                ):
                    raise Reject("image_format")
                image.load()
            value = m.data
        else:
            value = np.asarray(json.loads(m.data), dtype=float)
            if value.shape != (len(CAT["joints"]),) or not np.isfinite(value).all():
                raise Reject("invalid_vector")
        series.append((m.log_time, value))
    if any(len(s) < 2 for s in streams.values()):
        raise Reject("missing_stream")
    period = 10**9 // CAT["fps"]
    times = {k: [t for t, _ in s] for k, s in streams.items()}
    rows = []
    for j, (t, cmd) in enumerate(streams["command"]):
        if j and t - times["command"][j - 1] != period:
            raise Reject("command_gap")
        row = {
            "frame_index": j,
            "timestamp": j / CAT["fps"],
            "time_ns": t,
            "action": cmd.tolist(),
        }
        for k in ("state", "front"):
            idx = bisect_right(times[k], t) - 1
            if idx < 0 or t - times[k][idx] > CAT["max_age_ms"] * 10**6:
                raise Reject("stale_" + k)
            row[k + "_ns"], row[k] = streams[k][idx]
        delta = cmd - row["state"]
        if np.max(abs(delta)) > CAT["max_step_rad"]:
            raise Reject("unsafe_delta")
        row["state"] = row["state"].tolist()
        row["delta"] = delta.tolist()
        rows.append(row)
    return rows


def prepare(src, run, key):
    item = load_plan(run)["episodes"][identifier(key)]
    data = (src / f"{key}.mcap").read_bytes()
    if digest(data) != item["sha256"]:
        raise ValueError("input changed")
    try:
        rows = align(data)
    except Reject as error:
        result = {"rejected": str(error)}
    else:
        output = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), output, compression="zstd")
        blob = output.getvalue()
        commit(run / f"{key}.parquet", blob)
        result = {"rows": len(rows), "sha256": digest(blob)}
    commit(run / f"{key}.json.result", encode(result))


def checked_table(run, key, entry):
    data = (run / f"{identifier(key)}.parquet").read_bytes()
    if digest(data) != entry["sha256"]:
        raise ValueError("output changed")
    table = pq.read_table(pa.BufferReader(data), use_threads=False)
    if table.num_rows != entry["rows"]:
        raise ValueError("row count")
    return table


def publish(run):
    p = load_plan(run)
    accepted, rejected, train = {}, {}, []
    for key, item in p["episodes"].items():
        result = read(run / f"{key}.json.result")
        if "rejected" in result:
            rejected[key] = result["rejected"]
            continue
        table = checked_table(run, key, result)
        accepted[key] = {
            **result,
            "split": item["split"],
            "task": item["task"],
            "scene": item["scene"],
        }
        if item["split"] == "train":
            train.extend(table.column("action").to_pylist())
    if not train or not any(e["split"] == "val" for e in accepted.values()):
        raise ValueError("empty split")
    manifest = dict(
        format="episode-parquet-v1",
        catalog=CAT,
        plan_sha256=digest(encode(p)),
        accepted=accepted,
        rejected=rejected,
        train_action_mean=np.mean(train, axis=0).tolist(),
        train_action_std=np.std(train, axis=0).tolist(),
    )
    manifest["version"] = digest(encode(manifest))
    commit(run / "manifest.json", encode(manifest))
    return manifest


def snapshot(run):
    m = read(run / "manifest.json")
    version = m.pop("version")
    if (
        digest(encode(m)) != version
        or digest(encode(load_plan(run))) != m["plan_sha256"]
    ):
        raise ValueError("snapshot mismatch")
    return m


def local(src, run):
    for key in plan(src, run):
        prepare(src, run, key)
    return publish(run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("op", choices=[*CAT["operators"], "local"])
    parser.add_argument("source", type=Path)
    parser.add_argument("run", type=Path)
    parser.add_argument("--key")
    parser.add_argument("--fanout", type=Path)
    args = parser.parse_args()
    if args.op == "plan":
        keys = plan(args.source, args.run)
        if args.fanout:
            args.fanout.write_bytes(encode(keys))
        print(keys)
    elif args.op == "prepare":
        prepare(args.source, args.run, args.key)
    else:
        print(
            json.dumps(
                publish(args.run)
                if args.op == "publish"
                else local(args.source, args.run),
                indent=2,
            )
        )
