"""Rebuild the published charts from synthetic MCAP and the release manifest."""

import sys
from pathlib import Path
from bisect import bisect_right

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from mcap.reader import make_reader
from pipeline import read, snapshot, checked_table

base = Path(sys.argv[1])
raw, run = base / "raw", base / "run"
release = snapshot(run)
fig, axes = plt.subplots(1, 2, figsize=(10, 3.7), layout="constrained")
blue, green, red = "#195bbb", "#087f73", "#bc4327"
for ax in axes:
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.grid(axis="x", alpha=0.15)
    ax.set_axisbelow(True)
for i, item in enumerate(read(raw / "source.json")["episodes"]):
    key = item["id"]
    times = {"state": [], "command": []}
    with (raw / (key + ".mcap")).open("rb") as f:
        for _, c, m in make_reader(f).iter_messages():
            if c.topic in times:
                times[c.topic].append(m.log_time)
    state = times["state"]
    age = max(t - state[bisect_right(state, t) - 1] for t in times["command"]) / 1e6
    accepted = key in release["accepted"]
    color = (blue if item["split"] == "train" else green) if accepted else red
    axes[0].barh(key, age, color=color, height=0.52)
    axes[0].text(age + 0.4, i, f"{age:g} ms", va="center", color=color)
    if accepted:
        rows = checked_table(run, key, release["accepted"][key]).to_pylist()
        axes[1].plot(
            [r["timestamp"] for r in rows],
            [r["state"][0] for r in rows],
            color=color,
            lw=2.5,
        )
        axes[1].text(1.96, rows[-1]["state"][0], key, color=color, va="center")
axes[0].axvline(10, ls="--", color="#555")
axes[0].text(10.4, 0, "10 ms limit", va="center")
axes[0].set(xlim=(0, 25), xlabel="Max. state age at command (ms)")
axes[0].invert_yaxis()
axes[1].set(
    xlim=(0, 2.4), ylim=(-0.04, 0.76), xlabel="Time (s)", ylabel="Shoulder angle (rad)"
)
axes[1].text(0.1, 0.68, "Train  40 frames", color=blue)
axes[1].text(0.1, 0.61, "Validation  40 frames", color=green)
for ax, title in zip(axes, ["01    Alignment check", "02    Accepted episodes"]):
    ax.set_title(title, loc="left", weight="bold", pad=14)
fig.savefig("alignment.png", dpi=160)
