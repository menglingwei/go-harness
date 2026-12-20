"""Produce a tiny MCAP fixture. All time values in the file are nanoseconds."""

import io
import json
from pathlib import Path
from mcap.writer import Writer
from PIL import Image, ImageDraw


def generate(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    items = []
    for i in range(5):
        name = f"arm-{i}"
        with (root / f"{name}.mcap").open("wb") as f:
            writer = Writer(f)
            writer.start()
            channels = {
                t: writer.register_channel(t, enc, 0)
                for t, enc in [("state", "json"), ("command", "json"), ("front", "png")]
            }
            for j in range(20):
                t = 100_000_000 * (j + 1)
                q = [0.1 * i + j * 0.02, 0.2 - j * 0.01]
                target = [q[0] + 0.02, q[1] - 0.01]
                image = Image.new("RGB", (64, 64), "white")
                ImageDraw.Draw(image).ellipse(
                    (j * 2, 10 + i * 5, j * 2 + 8, 18 + i * 5), fill="red"
                )
                buf = io.BytesIO()
                image.save(buf, "PNG")
                for topic, at, data in [
                    (
                        "state",
                        t - (20_000_000 if i == 4 else 2_000_000),
                        json.dumps(q).encode(),
                    ),
                    ("front", t - 1_000_000, buf.getvalue()),
                    ("command", t, json.dumps(target).encode()),
                ]:
                    writer.add_message(channels[topic], at, data, at)
            writer.finish()
        items.append(
            dict(
                id=name,
                scene=f"table-{i // 2}",
                split="train" if i < 2 else "val",
                task="Move the red marker to the right",
            )
        )
    (root / "source.json").write_text(
        json.dumps({"profile": "arm-json-v1", "episodes": items}, indent=2)
    )


if __name__ == "__main__":
    import sys

    generate(sys.argv[1])
