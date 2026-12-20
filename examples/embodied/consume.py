"""Offline training smoke test, or optional LeRobot v3 image export."""

import argparse
import io
from pathlib import Path

import numpy as np
from PIL import Image
from pipeline import checked_table, snapshot


def rows(run, m, split):
    for key, entry in m["accepted"].items():
        if entry["split"] == split:
            yield key, checked_table(run, key, entry).to_pylist()


def baseline(run):
    m = snapshot(run)

    def xy(split):
        frames = [r for _, ep in rows(run, m, split) for r in ep]
        return np.array([r["state"] + [1.0] for r in frames]), np.array(
            [r["action"] for r in frames]
        )

    x, y = xy("train")
    weights = np.linalg.lstsq(x, y, rcond=None)[0]
    vx, vy = xy("val")
    return dict(train=len(x), val=len(vx), mae_rad=float(abs(vx @ weights - vy).mean()))


def export(run, out):
    from lerobot.datasets.lerobot_dataset import LeRobotDataset

    m = snapshot(run)
    cat = m["catalog"]
    vector = {
        "dtype": "float32",
        "shape": (len(cat["joints"]),),
        "names": cat["joints"],
    }
    for split in ("train", "val"):
        ds = LeRobotDataset.create(
            repo_id=f"local/arm-{split}",
            root=out / split,
            robot_type=cat["profile"],
            fps=cat["fps"],
            use_videos=False,
            features={
                "observation.state": vector,
                "action": vector,
                "observation.images.front": {
                    "dtype": "image",
                    "shape": (64, 64, 3),
                    "names": ["height", "width", "channels"],
                },
            },
        )
        for key, episode in rows(run, m, split):
            for r in episode:
                ds.add_frame(
                    {
                        "task": m["accepted"][key]["task"],
                        "observation.state": np.array(r["state"], dtype=np.float32),
                        "action": np.array(r["action"], dtype=np.float32),
                        "observation.images.front": np.asarray(
                            Image.open(io.BytesIO(r["front"]))
                        ),
                    }
                )
            ds.save_episode()
        ds.finalize()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=Path)
    parser.add_argument("--lerobot", type=Path)
    args = parser.parse_args()
    if args.lerobot:
        export(args.run, args.lerobot)
    else:
        print(baseline(args.run))
